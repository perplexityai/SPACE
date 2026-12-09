//! System-template build runner for runtime upgrades (`--environment`,
//! `Idempotency-Key` recovery, `409` conflict handling, and twin tracking).

use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

use clap::{ArgGroup, Args};
use jiff::{SignedDuration, Timestamp};
use pplx_space_content_digest::ContentHash;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_template_model::{
    BuildRunId, SystemTemplate, TemplateBuildJobState, TemplateName, TemplateReference, TemplateTag,
};
use reqwest::header::HeaderValue;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{
    StateFileError, UpgradeStateStore, decode,
    guards::{
        TemplateReleaseRow, UpgradeOpCommon, api_error, error_is_retryable_conflict,
        has_non_digest_tags, render_guard_result,
    },
    records::{PendingBuildJob, parse_duration_arg},
    render_output,
    state::{ClusterIdentity, StateFileLock, UpgradeState},
};
use crate::admin_client::{AdminClient, CliError};

const CONFLICT_RETRY_DELAY: Duration = Duration::from_millis(200);
const MAX_CONFLICT_RETRIES: usize = 5;

const MAX_BUILD_LIST_LIMIT: usize = 50;
// Window within which a missing builder `state` (`None`) or a full 50-row newest-first page
// could still represent a live build; older rows are historical and pruned from build-manager.
const ACTIVE_BUILD_WINDOW: SignedDuration = SignedDuration::from_hours(2);
// Safe margin inside the server's 24-hour idempotency reservation TTL; key-only
// receipts older than this are refused rather than replayed as fresh builds.
const KEY_REPLAY_RETENTION_WINDOW: SignedDuration = SignedDuration::from_hours(23);
// Wait safely past the server's 24-hour idempotency reservation TTL + admission timeout
// before allowing `--clear-pending --force` to discard a key-only (`job_id: None`) receipt.
const KEY_CLEAR_QUARANTINE_WINDOW: SignedDuration = SignedDuration::from_hours(25);

#[derive(Args)]
#[command(group(ArgGroup::new("pending_op").args(["settle_pending", "clear_pending"]).conflicts_with_all(["template", "environment", "base", "publish_tags", "drill"])))]
pub(crate) struct RuntimeUpgradeBuildArgs {
    #[arg(required_unless_present = "pending_op")]
    pub(crate) template: Option<SystemTemplate>,
    #[arg(long, required_unless_present = "pending_op")]
    pub(crate) environment: Option<EnvironmentReference>,
    #[arg(long)]
    pub(crate) base: Option<TemplateReference>,
    #[arg(long = "publish-tag")]
    pub(crate) publish_tags: Vec<TemplateTag>,
    #[arg(long, conflicts_with = "settle_pending")]
    pub(crate) force: bool,
    #[arg(long)]
    pub(crate) drill: bool,
    #[arg(long)]
    pub(crate) settle_pending: bool,
    #[arg(long)]
    pub(crate) clear_pending: bool,
    #[arg(long, value_parser = parse_duration_arg, default_value = "30m")]
    pub(crate) timeout: Duration,
    #[command(flatten)]
    pub(crate) common: UpgradeOpCommon,
}

#[derive(Clone, Copy)]
pub(super) struct BuildRunnerContext<'a> {
    pub(super) client: &'a AdminClient,
    pub(super) store: &'a UpgradeStateStore,
    pub(super) deadline: Instant,
    pub(super) poll_interval: Duration,
    pub(super) dry_run: bool,
}

#[derive(Clone, Copy)]
struct IdempotentPostOptions {
    deadline: Instant,
    retry_delay: Option<Duration>,
    max_attempts: usize,
}

struct IdempotentBuildRequest {
    header_value: HeaderValue,
    payload: Value,
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct BuildEnvelope {
    pub(super) job_id: BuildRunId,
    #[serde(default)]
    pub(super) template_name: Option<SystemTemplate>,
    #[serde(default)]
    pub(super) created_at: Option<String>,
    #[serde(default)]
    pub(super) state: Option<TemplateBuildJobState>,
    #[serde(default)]
    pub(super) content_hash: Option<ContentHash>,
    #[serde(default)]
    pub(super) error: Option<String>,
}

#[derive(Serialize)]
struct BuildReport {
    #[serde(flatten)]
    job: PendingBuildJob,
    dry_run: bool,
    release_id: Option<Uuid>,
    resumed_existing: bool,
}

impl PendingBuildJob {
    pub(super) fn from_args(args: &RuntimeUpgradeBuildArgs) -> Result<Self, CliError> {
        let template_name = args
            .template
            .ok_or_else(|| CliError::Argument("missing template".into()))?;
        let environment = args
            .environment
            .ok_or_else(|| CliError::Argument("missing --environment".into()))?;
        if args.drill && !args.publish_tags.is_empty() {
            return Err(CliError::Argument("--drill forbids --publish-tag".into()));
        }
        if let Some(base_ref) = &args.base
            && (template_name != SystemTemplate::CodeRuntime || base_ref.name().as_str() != "seed")
        {
            return Err(CliError::Argument(
                "--base needs code-runtime + seed".into(),
            ));
        }
        Ok(Self {
            idempotency_key: Uuid::now_v7(),
            template_name,
            environment,
            base: args.base.clone(),
            force: args.force || args.drill,
            publish_tags: args.publish_tags.clone(),
            drill: args.drill,
            submitted_at: Timestamp::now(),
            job_id: None,
            terminal_state: None,
            content_hash: None,
            error: None,
            prior_release_ids: None,
            cluster_verified: true,
        })
    }

    fn matches_active(&self, candidate: &Self) -> bool {
        self.terminal_state.is_none()
            && (self.template_name, self.environment, &self.base)
                == (
                    candidate.template_name,
                    candidate.environment,
                    &candidate.base,
                )
            && (self.force, &self.publish_tags, self.drill)
                == (candidate.force, &candidate.publish_tags, candidate.drill)
    }

    fn release_template_name(&self) -> TemplateName {
        TemplateName::from(self.template_name)
    }

    pub(super) fn has_live_idempotency_window(&self) -> bool {
        let age = Timestamp::now().duration_since(self.submitted_at);
        !age.is_negative() && age < KEY_REPLAY_RETENTION_WINDOW
    }
}

impl UpgradeState {
    pub(super) fn upsert_pending_build(&mut self, job: PendingBuildJob) {
        let key = job.idempotency_key;
        match self
            .pending_builds
            .iter_mut()
            .find(|existing| existing.idempotency_key == key)
        {
            Some(slot) => *slot = job,
            None => self.pending_builds.push(job),
        }
    }
}

fn is_in_flight(state: TemplateBuildJobState) -> bool {
    state == TemplateBuildJobState::Pending || state == TemplateBuildJobState::Running
}

fn remaining_until_deadline(deadline: Instant) -> Result<Duration, CliError> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|duration| !duration.is_zero())
        .ok_or_else(|| CliError::Transport("build operation timed out".into()))
}

async fn send_before_deadline_with_timeout(
    client: &AdminClient,
    request: reqwest::RequestBuilder,
    deadline: Instant,
    max_request_timeout: Duration,
) -> Result<(u16, String), CliError> {
    let remaining = remaining_until_deadline(deadline)?;
    let request_timeout = remaining.min(max_request_timeout);
    tokio::time::timeout(
        remaining,
        client.send_raw_with_timeout(request, request_timeout),
    )
    .await
    .map_err(|_| CliError::Transport("build operation timed out".into()))?
}

async fn send_before_deadline(
    client: &AdminClient,
    request: reqwest::RequestBuilder,
    deadline: Instant,
) -> Result<(u16, String), CliError> {
    const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
    send_before_deadline_with_timeout(client, request, deadline, DEFAULT_REQUEST_TIMEOUT).await
}

async fn sleep_before_deadline(duration: Duration, deadline: Instant) -> Result<(), CliError> {
    tokio::time::sleep(duration.min(remaining_until_deadline(deadline)?)).await;
    Ok(())
}

async fn fetch_releases_before_deadline(
    ctx: &BuildRunnerContext<'_>,
) -> Result<Vec<TemplateReleaseRow>, CliError> {
    let url = ctx.client.admin_url("/template-releases");
    let (status, body) =
        send_before_deadline(ctx.client, ctx.client.http.get(url), ctx.deadline).await?;
    match status {
        200..=299 => decode(&body, "/template-releases"),
        _ => Err(api_error(status, body)),
    }
}

pub(super) fn extract_conflict_job_id(body: &str) -> Option<BuildRunId> {
    let parsed = serde_json::from_str::<Value>(body).ok()?;
    let detail_value = parsed
        .get("details")
        .and_then(Value::as_array)
        .and_then(|details| {
            details
                .iter()
                .find_map(|e| (e.get("key")?.as_str()? == "job_id").then_some(e.get("value")?))
        });
    detail_value
        .or_else(|| parsed.get("job_id"))
        .or_else(|| parsed.get("existing_job_id"))?
        .as_str()?
        .parse()
        .ok()
}

fn resolve_built_release_id(
    releases: &[TemplateReleaseRow],
    known_environments: &BTreeMap<Uuid, EnvironmentReference>,
    job: &PendingBuildJob,
    content_hash: &ContentHash,
) -> Result<Uuid, CliError> {
    let release_name = job.release_template_name();
    let (target_env, template) = (job.environment, job.template_name);
    let same_digest_rows: Vec<_> = releases
        .iter()
        .filter(|r| {
            r.template_name == release_name && r.is_firecracker() && &r.content_hash == content_hash
        })
        .collect();
    let env_matched: Vec<_> = same_digest_rows
        .iter()
        .copied()
        .filter(|r| known_environments.get(&r.id).copied() == Some(target_env))
        .collect();
    match env_matched.as_slice() {
        [row] => return Ok(row.id),
        [_, _, ..] => {
            return Err(CliError::Decode(format!(
                "ambiguous {template}@{content_hash}"
            )));
        }
        [] => {}
    }
    let Some(prior_ids) = &job.prior_release_ids else {
        return Err(CliError::Decode(format!(
            "cannot verify release ownership for {template}@{content_hash} on {target_env} without prior_release_ids"
        )));
    };
    let (prior_same_digest, newly_created): (Vec<_>, Vec<_>) = same_digest_rows
        .into_iter()
        .partition(|r| prior_ids.contains(&r.id));
    let tags_match_request = |row: &TemplateReleaseRow| {
        !(job.drill && has_non_digest_tags(&row.tags, &row.content_hash))
            && job
                .publish_tags
                .iter()
                .all(|expected| row.tags.iter().any(|actual| actual == expected.as_str()))
    };
    match newly_created.as_slice() {
        // `/admin/api/v1/template-releases` omits execution metadata; single-flight submission
        // plus one newly inserted row (including a newly registered twin of an existing digest)
        // bounds attribution to a fresh upload.
        [row] if !known_environments.contains_key(&row.id) && tags_match_request(row) => Ok(row.id),
        _ => Err(CliError::Decode(format!(
            "cannot verify server-side environment {target_env} for {template}@{content_hash} (prior={}, new={})",
            prior_same_digest.len(),
            newly_created.len()
        ))),
    }
}

fn build_idempotent_request(job: &PendingBuildJob) -> Result<IdempotentBuildRequest, CliError> {
    let header_value = HeaderValue::from_str(&job.idempotency_key.to_string())
        .map_err(|err| CliError::Decode(err.to_string()))?;
    let payload = json!({
        "environment": job.environment,
        "base": job.base,
        "force": job.force,
        "publish_tags": job.publish_tags,
    });
    Ok(IdempotentBuildRequest {
        header_value,
        payload,
    })
}

async fn post_with_idempotency_key(
    ctx: &BuildRunnerContext<'_>,
    options: IdempotentPostOptions,
    url: &str,
    request: &IdempotentBuildRequest,
) -> Result<(u16, String), CliError> {
    let mut attempts = 0;
    loop {
        let http_req = ctx
            .client
            .http
            .post(url)
            .header("Idempotency-Key", request.header_value.clone())
            .json(&request.payload);
        let (status, body) = send_before_deadline_with_timeout(
            ctx.client,
            http_req,
            options.deadline,
            Duration::MAX,
        )
        .await?;
        attempts += 1;
        let retryable_409 = status == 409
            && extract_conflict_job_id(&body).is_none()
            && error_is_retryable_conflict(&body);
        if attempts < options.max_attempts
            && ((500..600).contains(&status) || retryable_409)
            && let Some(delay) = options.retry_delay
        {
            sleep_before_deadline(delay, options.deadline).await?;
            verify_cluster_identity(ctx).await?;
            continue;
        }
        return Ok((status, body));
    }
}

async fn poll_until_terminal(
    ctx: &BuildRunnerContext<'_>,
    template_name: SystemTemplate,
    job_id: BuildRunId,
) -> Result<(TemplateBuildJobState, BuildEnvelope), CliError> {
    let url = ctx
        .client
        .admin_url(format!("/templates/{template_name}/builds/{job_id}"));
    loop {
        match send_before_deadline(ctx.client, ctx.client.http.get(&url), ctx.deadline).await {
            Ok((200..=299, body)) => {
                let env: BuildEnvelope = decode(&body, "build status")?;
                let matches = env.job_id == job_id && env.template_name == Some(template_name);
                let Some(state) = env.state.filter(|_| matches) else {
                    return Err(CliError::Decode("build status mismatch".into()));
                };
                if !is_in_flight(state) && state != TemplateBuildJobState::Unspecified {
                    return Ok((state, env));
                }
            }
            Ok((500..=599, _)) => {}
            Ok((status, body)) => return Err(api_error(status, body)),
            Err(err) if remaining_until_deadline(ctx.deadline).is_err() => return Err(err),
            Err(CliError::Transport(_)) => {}
            Err(err) => return Err(err),
        }
        sleep_before_deadline(ctx.poll_interval, ctx.deadline).await?;
    }
}

fn has_live_replay_window(submitted_at: Timestamp) -> bool {
    Timestamp::now().duration_since(submitted_at) < KEY_REPLAY_RETENTION_WINDOW
}

pub(super) type ProbeCtx<'a> = (&'a AdminClient, Instant, Option<Duration>);

pub(super) async fn probe_key_conflict(
    (client, deadline, retry_delay): ProbeCtx<'_>,
    header_value: &HeaderValue,
) -> Result<bool, CliError> {
    let options = IdempotentPostOptions {
        deadline,
        retry_delay,
        max_attempts: if retry_delay.is_some() { usize::MAX } else { 1 },
    };
    let probe_url = client.admin_url("/system-templates/code-runtime/builds");
    let probe_req = IdempotentBuildRequest {
        header_value: header_value.clone(),
        payload: json!({
            "base": "seed@sha256:0000000000000000000000000000000000000000000000000000000000000000"
        }),
    };
    let (probe_status, probe_body) =
        post_with_idempotency_key(client, options, &probe_url, &probe_req).await?;
    if probe_status == 404 {
        return Ok(false);
    }
    if probe_status == 409 && error_is_retryable_conflict(&probe_body) {
        let s = header_value.to_str().unwrap_or("");
        return Err(CliError::Argument(format!("active submission {s}")));
    }
    if probe_status != 409
        || !probe_body
            .to_ascii_lowercase()
            .contains("different request")
    {
        return Err(api_error(probe_status, probe_body));
    }
    Ok(true)
}

fn expired_key_replay_error(job: &PendingBuildJob) -> CliError {
    CliError::Argument(format!(
        "pending build {} has no recorded job_id and its replay window expired (submitted_at={}); inspect /templates/{}/builds and /template-releases before --clear-pending --force",
        job.idempotency_key, job.submitted_at, job.template_name
    ))
}

fn missing_job_id_error(job: &PendingBuildJob) -> CliError {
    CliError::Argument(format!(
        "pending build {} has no recorded job_id; rerun `runtime upgrade build {}` with the original arguments to replay its idempotency key, or inspect /templates/{}/builds and /template-releases before --clear-pending --force",
        job.idempotency_key, job.template_name, job.template_name
    ))
}

async fn verify_cluster_identity(ctx: &BuildRunnerContext<'_>) -> Result<(), CliError> {
    let (status, body) = send_before_deadline(
        ctx.client,
        ctx.client.http.get(ctx.client.admin_url("/cluster")),
        ctx.deadline,
    )
    .await?;
    if !(200..300).contains(&status) {
        return Err(api_error(status, body));
    }
    let live: ClusterIdentity = decode(&body, "cluster")?;
    let expected = ctx.store.cluster();
    if live.id != expected.id {
        return Err(live
            .mismatch(ctx.store.path(), expected.id, Some(expected.name.clone()))
            .into());
    }
    Ok(())
}

async fn save_verified_state(
    ctx: &BuildRunnerContext<'_>,
    state: &UpgradeState,
    held_lock: Option<&StateFileLock>,
) -> Result<(), CliError> {
    verify_cluster_identity(ctx).await?;
    Ok(ctx.store.save(state, held_lock)?)
}

fn is_cluster_mismatch(err: &CliError) -> bool {
    matches!(
        err,
        CliError::StateFile(StateFileError::ClusterMismatch { .. })
    )
}

fn save_pending_job_unchecked(
    ctx: &BuildRunnerContext<'_>,
    held_lock: Option<&StateFileLock>,
    job: &PendingBuildJob,
) -> Result<(), CliError> {
    if held_lock.is_none() {
        return Ok(ctx.store.update(|s| s.upsert_pending_build(job.clone()))?);
    }
    let mut state = ctx
        .store
        .load_with_lock(held_lock)?
        .unwrap_or_else(|| UpgradeState::new(ctx.store.cluster()));
    state.upsert_pending_build(job.clone());
    Ok(ctx.store.save(&state, held_lock)?)
}

async fn save_pending_job(
    ctx: &BuildRunnerContext<'_>,
    held_lock: Option<&StateFileLock>,
    job: &PendingBuildJob,
) -> Result<(), CliError> {
    verify_cluster_identity(ctx).await?;
    save_pending_job_unchecked(ctx, held_lock, job)
}

async fn submit_job(
    ctx: &BuildRunnerContext<'_>,
    held_lock: Option<&StateFileLock>,
    job: &mut PendingBuildJob,
) -> Result<BuildRunId, CliError> {
    let build_url = ctx
        .client
        .admin_url(format!("/system-templates/{}/builds", job.template_name));
    let request = build_idempotent_request(job)?;
    let options = IdempotentPostOptions {
        deadline: ctx.deadline,
        retry_delay: Some(CONFLICT_RETRY_DELAY),
        max_attempts: MAX_CONFLICT_RETRIES,
    };
    let (status, body) = match post_with_idempotency_key(ctx, options, &build_url, &request).await {
        Ok(outcome) => outcome,
        Err(err) if is_cluster_mismatch(&err) => return Err(err),
        Err(err) => {
            job.error = Some(err.to_string());
            save_pending_job(ctx, held_lock, job).await?;
            return Err(err);
        }
    };
    if (200..300).contains(&status) {
        let env: BuildEnvelope = decode(&body, "build start")?;
        if env.template_name != Some(job.template_name) {
            return Err(CliError::Decode("template mismatch".into()));
        }
        job.job_id = Some(env.job_id);
        match verify_cluster_identity(ctx).await {
            Ok(()) => {
                job.cluster_verified = true;
                save_pending_job_unchecked(ctx, held_lock, job)?;
                return Ok(env.job_id);
            }
            Err(err) if is_cluster_mismatch(&err) => {
                job.job_id = None;
                return Err(err);
            }
            Err(err) => {
                job.cluster_verified = false;
                job.error = Some(err.to_string());
                save_pending_job_unchecked(ctx, held_lock, job)?;
                return Err(err);
            }
        }
    }
    // Never adopt `details.job_id` from a 409 `OutcomeUnknown` response: the
    // server records `MaybeAccepted { job_id }` both when job persistence failed
    // and when an older builder did not acknowledge `--environment`.
    job.error = Some(body.clone());
    save_pending_job(ctx, held_lock, job).await?;
    Err(api_error(status, body))
}

async fn drive_to_completion(
    ctx: &BuildRunnerContext<'_>,
    submission_lock: Option<StateFileLock>,
    job: &mut PendingBuildJob,
) -> Result<Uuid, CliError> {
    let key = job.idempotency_key;
    let job_id = match job.job_id {
        Some(existing_id) => {
            drop(submission_lock);
            if !job.cluster_verified {
                verify_cluster_identity(ctx).await?;
                job.cluster_verified = true;
                let lock = ctx.store.lock_for_capture()?;
                if let Some(mut state) = ctx.store.load_with_lock(lock.as_ref())?
                    && let Some(existing) = state
                        .pending_builds
                        .iter_mut()
                        .find(|e| e.idempotency_key == key && e.job_id == Some(existing_id))
                {
                    existing.cluster_verified = true;
                    ctx.store.save(&state, lock.as_ref())?;
                }
            }
            existing_id
        }
        None => {
            let started_id = submit_job(ctx, submission_lock.as_ref(), job).await?;
            drop(submission_lock);
            started_id
        }
    };
    let (terminal_state, final_env) = poll_until_terminal(ctx, job.template_name, job_id).await?;
    (job.terminal_state, job.content_hash, job.error) = (
        Some(terminal_state),
        final_env.content_hash,
        final_env.error.clone(),
    );
    if terminal_state == TemplateBuildJobState::Succeeded {
        let Some(content_hash) = final_env.content_hash else {
            return Err(CliError::Decode("missing content_hash".into()));
        };
        let releases = fetch_releases_before_deadline(ctx).await?;
        let known_envs = ctx
            .store
            .load()?
            .map(|s| s.release_environments)
            .unwrap_or_default();
        let release_id = resolve_built_release_id(&releases, &known_envs, job, &content_hash)?;
        let target_env = job.environment;
        let is_new_drill = job.drill
            && job
                .prior_release_ids
                .as_ref()
                .is_some_and(|priors| !priors.contains(&release_id));
        let lock = ctx.store.lock_for_capture()?;
        if let Some(mut state) = ctx.store.load_with_lock(lock.as_ref())?
            && state
                .pending_builds
                .iter()
                .any(|e| e.idempotency_key == key && e.job_id == Some(job_id))
        {
            if !job.drill {
                state.drill_release_ids.retain(|id| *id != release_id);
                if !state.rebuilt_release_ids.contains(&release_id) {
                    state.rebuilt_release_ids.push(release_id);
                }
            } else if is_new_drill
                && !state.rebuilt_release_ids.contains(&release_id)
                && !state.drill_release_ids.contains(&release_id)
            {
                state.drill_release_ids.push(release_id);
            }
            state.release_environments.insert(release_id, target_env);
            state.pending_builds.retain(|e| e.idempotency_key != key);
            save_verified_state(ctx, &state, lock.as_ref()).await?;
            return Ok(release_id);
        }
        return Err(CliError::Argument(format!(
            "pending build {key} was removed before completion could be recorded; release {release_id} was not bound in state"
        )));
    }
    let lock = ctx.store.lock_for_capture()?;
    if let Some(mut state) = ctx.store.load_with_lock(lock.as_ref())?
        && state
            .pending_builds
            .iter()
            .any(|e| e.idempotency_key == key && e.job_id == Some(job_id))
    {
        state.upsert_pending_build(job.clone());
        save_verified_state(ctx, &state, lock.as_ref()).await?;
    }
    let error = final_env
        .error
        .unwrap_or_else(|| "template build failed".into());
    Err(CliError::Build {
        job_id: job_id.to_string(),
        state: terminal_state,
        content_hash: final_env.content_hash,
        error,
    })
}

async fn settle_pending_builds(
    ctx: &BuildRunnerContext<'_>,
) -> Result<(usize, BTreeMap<Uuid, (PendingBuildJob, Uuid)>), CliError> {
    let mut completed_by_key = BTreeMap::new();
    let initial_jobs = ctx
        .store
        .load()?
        .map(|s| s.pending_builds)
        .unwrap_or_default();
    let mut settled_count = 0;
    for mut job in initial_jobs {
        if job.terminal_state.is_some() {
            continue;
        }
        if job.job_id.is_none() {
            if ctx.dry_run {
                return Err(missing_job_id_error(&job));
            }
            // Serialize against any live `run_build` holding `flock` across
            // `[save(job_id: None) .. submit_job() .. save(job_id: Some(id))]`.
            let lock = ctx.store.lock_for_capture()?;
            let state = ctx
                .store
                .load_with_lock(lock.as_ref())?
                .unwrap_or_else(|| UpgradeState::new(ctx.store.cluster()));
            let Some(current_job) = state
                .pending_builds
                .iter()
                .find(|e| e.idempotency_key == job.idempotency_key)
                .cloned()
            else {
                continue;
            };
            if current_job.terminal_state.is_some() {
                continue;
            }
            job = current_job;
            if job.job_id.is_none() {
                return Err(missing_job_id_error(&job));
            }
        }
        if ctx.dry_run {
            settled_count += 1;
            continue;
        }
        let key = job.idempotency_key;
        settled_count += 1;
        let release_id = drive_to_completion(ctx, None, &mut job).await?;
        completed_by_key.insert(key, (job, release_id));
    }
    Ok((settled_count, completed_by_key))
}

async fn ensure_no_live_builds(
    ctx: &BuildRunnerContext<'_>,
    template_name: &TemplateName,
) -> Result<(), CliError> {
    let list_url = ctx.client.admin_url(format!(
        "/templates/{template_name}/builds?limit={MAX_BUILD_LIST_LIMIT}"
    ));
    let rows: Vec<BuildEnvelope> = match send_before_deadline(
        ctx.client,
        ctx.client.http.get(list_url),
        ctx.deadline,
    )
    .await?
    {
        (200..=299, body) => decode(&body, "template builds")?,
        (404, _) => Vec::new(),
        (status, body) => return Err(api_error(status, body)),
    };
    let cutoff = Timestamp::now()
        .checked_sub(ACTIVE_BUILD_WINDOW)
        .unwrap_or(Timestamp::MIN);
    let parse_created_at = |row: &BuildEnvelope| {
        row.created_at
            .as_deref()
            .and_then(|raw| raw.parse::<Timestamp>().ok())
    };
    let is_live = |state| is_in_flight(state) || state == TemplateBuildJobState::Unspecified;
    for row in &rows {
        let within_active_window = parse_created_at(row).is_none_or(|ts| ts >= cutoff);
        let blocks = match row.state {
            Some(state) => is_live(state),
            None => within_active_window,
        };
        if blocks {
            return Err(CliError::Argument(format!("active job {}", row.job_id)));
        }
    }
    let page_reached_past_window = rows
        .last()
        .and_then(parse_created_at)
        .is_some_and(|ts| ts < cutoff);
    if rows.len() >= MAX_BUILD_LIST_LIMIT && !page_reached_past_window {
        return Err(CliError::Argument(format!(
            "cannot verify no active {template_name} builds: server returned {MAX_BUILD_LIST_LIMIT} recent jobs within the active build window (page limit)"
        )));
    }
    Ok(())
}

async fn clear_pending_builds(
    ctx: &BuildRunnerContext<'_>,
    force: bool,
) -> Result<(usize, usize), CliError> {
    let lock = ctx.store.lock_for_capture()?;
    let mut state = ctx
        .store
        .load_with_lock(lock.as_ref())?
        .unwrap_or_else(|| UpgradeState::new(ctx.store.cluster()));
    let mut unverified_count = 0;
    for job in &state.pending_builds {
        let resolved_job_id = match job.job_id {
            Some(existing_id) => Some(existing_id),
            None => {
                if !force {
                    return Err(missing_job_id_error(job));
                }
                let age = Timestamp::now().duration_since(job.submitted_at);
                if age < KEY_REPLAY_RETENTION_WINDOW {
                    return Err(CliError::Argument(format!(
                        "pending build {} has no recorded job_id and is still within the 23h replay window (submitted_at={}); rerun `runtime upgrade build {}` with the original arguments to resolve its job_id before clearing",
                        job.idempotency_key, job.submitted_at, job.template_name
                    )));
                }
                if age < KEY_CLEAR_QUARANTINE_WINDOW {
                    return Err(CliError::Argument(format!(
                        "pending build {} has no recorded job_id and its 25h reservation quarantine has not elapsed (submitted_at={}); wait until 25h after submission before running --clear-pending --force",
                        job.idempotency_key, job.submitted_at
                    )));
                }
                ensure_no_live_builds(ctx, &job.release_template_name()).await?;
                if ctx.dry_run {
                    unverified_count += 1;
                }
                None
            }
        };
        if let Some(job_id) = resolved_job_id {
            let url = ctx
                .client
                .admin_url(format!("/templates/{}/builds/{job_id}", job.template_name));
            let (status, body) =
                send_before_deadline(ctx.client, ctx.client.http.get(url), ctx.deadline).await?;
            if (200..300).contains(&status) {
                let env: BuildEnvelope = decode(&body, "build status")?;
                if env
                    .state
                    .is_none_or(|st| is_in_flight(st) || st == TemplateBuildJobState::Unspecified)
                {
                    return Err(CliError::Argument(format!("active build {job_id}")));
                }
                if env.state == Some(TemplateBuildJobState::Succeeded) && !force {
                    return Err(CliError::Argument(format!(
                        "build {job_id} succeeded; run --settle-pending to record its release before clearing, or pass --clear-pending --force to discard"
                    )));
                }
            } else if status == 404 {
                if !force {
                    return Err(CliError::Argument(format!(
                        "build {job_id} returned 404 (pruned or unknown); check template releases or run --settle-pending, or pass --clear-pending --force to discard"
                    )));
                }
            } else {
                return Err(api_error(status, body));
            }
        }
        if !force && resolved_job_id.is_some() {
            ensure_no_live_builds(ctx, &job.release_template_name()).await?;
        }
    }
    let cleared_count = state.pending_builds.len();
    if !ctx.dry_run && cleared_count > 0 {
        state.pending_builds.clear();
        save_verified_state(ctx, &state, lock.as_ref()).await?;
    }
    Ok((cleared_count, unverified_count))
}

fn verify_target_environment(
    store: &UpgradeStateStore,
    state: &UpgradeState,
    job: &PendingBuildJob,
) -> Result<(), CliError> {
    if !job.drill
        && let Some(recorded) = state.target_environment
        && recorded != job.environment
    {
        return Err(StateFileError::TargetMismatch {
            path: store.path().to_path_buf(),
            custom_path: store.is_custom_path(),
            recorded,
            requested: job.environment,
        }
        .into());
    }
    Ok(())
}

pub(super) async fn recover_concurrently_removed_match(
    ctx: &BuildRunnerContext<'_>,
    mut matched: PendingBuildJob,
    json_output: bool,
) -> Result<String, CliError> {
    if !matched.cluster_verified {
        verify_cluster_identity(ctx).await?;
        matched.cluster_verified = true;
    }
    let concurrent_err = || {
        CliError::Argument(format!(
            "pending build {} was concurrently removed before settlement completed; inspect state before retrying",
            matched.idempotency_key
        ))
    };
    let Some(job_id) = matched.job_id else {
        return Err(concurrent_err());
    };
    let (terminal_state, final_env) =
        poll_until_terminal(ctx, matched.template_name, job_id).await?;
    if terminal_state != TemplateBuildJobState::Succeeded {
        return Err(concurrent_err());
    }
    let Some(content_hash) = final_env.content_hash else {
        return Err(concurrent_err());
    };
    let releases = fetch_releases_before_deadline(ctx).await?;
    let Some(state) = ctx.store.load()? else {
        return Err(concurrent_err());
    };
    let release_id = resolve_built_release_id(
        &releases,
        &state.release_environments,
        &matched,
        &content_hash,
    )?;
    let bound = state.release_environments.get(&release_id) == Some(&matched.environment)
        && if !matched.drill {
            state.rebuilt_release_ids.contains(&release_id)
                && !state.drill_release_ids.contains(&release_id)
        } else {
            state.rebuilt_release_ids.contains(&release_id)
                || state.drill_release_ids.contains(&release_id)
                || matched
                    .prior_release_ids
                    .as_ref()
                    .is_some_and(|priors| priors.contains(&release_id))
        };
    if !bound {
        return Err(concurrent_err());
    }
    matched.terminal_state = Some(terminal_state);
    matched.content_hash = Some(content_hash);
    matched.error = None;
    render_build_report(
        &BuildReport {
            job: matched,
            dry_run: false,
            release_id: Some(release_id),
            resumed_existing: true,
        },
        json_output,
    )
}

fn render_build_report(report: &BuildReport, json_output: bool) -> Result<String, CliError> {
    render_output(report, json_output, |r| {
        let verb = if r.dry_run {
            "Dry run — would"
        } else {
            "Completed"
        };
        format!(
            "{verb} build {} on {} (job={:?}, release={:?})",
            r.job.template_name, r.job.environment, r.job.job_id, r.release_id
        )
    })
}

async fn run_build(
    ctx: &BuildRunnerContext<'_>,
    mut job: PendingBuildJob,
    json_output: bool,
) -> Result<String, CliError> {
    let initial_state = ctx.store.load()?;
    if let Some(state) = &initial_state {
        verify_target_environment(ctx.store, state, &job)?;
    }
    let pending_jobs = initial_state.map(|s| s.pending_builds).unwrap_or_default();
    let matched_existing = pending_jobs
        .iter()
        .find(|e| e.matches_active(&job))
        .cloned();
    if !pending_jobs.is_empty()
        && (matched_existing.is_none()
            || (matched_existing
                .as_ref()
                .is_some_and(|m| m.job_id.is_none())
                && pending_jobs.len() > 1))
    {
        return Err(CliError::Argument(format!(
            "refusing build: {} pending (settle or clear first)",
            pending_jobs.len()
        )));
    }
    if ctx.dry_run {
        if let Some(matched) = &matched_existing
            && matched.job_id.is_none()
            && !has_live_replay_window(matched.submitted_at)
        {
            return Err(expired_key_replay_error(matched));
        }
        if matched_existing.is_none() {
            ensure_no_live_builds(ctx, &job.release_template_name()).await?;
        }
        let resumed_existing = matched_existing.is_some();
        return render_build_report(
            &BuildReport {
                job: matched_existing.unwrap_or(job),
                dry_run: true,
                release_id: None,
                resumed_existing,
            },
            json_output,
        );
    }
    if let Some(matched) = matched_existing {
        if matched.job_id.is_none() {
            let lock = ctx.store.lock_for_capture()?;
            let mut active_job = ctx
                .store
                .load_with_lock(lock.as_ref())?
                .and_then(|s| {
                    s.pending_builds
                        .into_iter()
                        .find(|e| e.idempotency_key == matched.idempotency_key)
                })
                .ok_or_else(|| {
                    CliError::Argument(format!(
                        "pending build {} was concurrently removed before replay; inspect build history and template releases before retrying",
                        matched.idempotency_key
                    ))
                })?;
            if active_job.job_id.is_none() && !has_live_replay_window(active_job.submitted_at) {
                return Err(expired_key_replay_error(&active_job));
            }
            let release_id = drive_to_completion(ctx, lock, &mut active_job).await?;
            return render_build_report(
                &BuildReport {
                    job: active_job,
                    dry_run: false,
                    release_id: Some(release_id),
                    resumed_existing: true,
                },
                json_output,
            );
        }
        let live_ctx = BuildRunnerContext {
            dry_run: false,
            ..*ctx
        };
        let (_, mut completed_by_key) = settle_pending_builds(&live_ctx).await?;
        if let Some((settled_job, release_id)) = completed_by_key.remove(&matched.idempotency_key) {
            return render_build_report(
                &BuildReport {
                    job: settled_job,
                    dry_run: false,
                    release_id: Some(release_id),
                    resumed_existing: true,
                },
                json_output,
            );
        }
        return recover_concurrently_removed_match(&live_ctx, matched, json_output).await;
    }
    let release_name = job.release_template_name();
    ensure_no_live_builds(ctx, &release_name).await?;
    let prior_release_ids: Vec<Uuid> = fetch_releases_before_deadline(ctx)
        .await?
        .into_iter()
        .filter(|r| r.template_name == release_name && r.is_firecracker())
        .map(|r| r.id)
        .collect();
    job.prior_release_ids = Some(prior_release_ids);
    job.submitted_at = Timestamp::now();

    let (submission_lock, mut active_job, resumed_existing) = {
        let lock = ctx.store.lock_for_capture()?;
        let mut state = ctx
            .store
            .load_with_lock(lock.as_ref())?
            .unwrap_or_else(|| UpgradeState::new(ctx.store.cluster()));
        verify_target_environment(ctx.store, &state, &job)?;
        if !job.drill {
            let _ = state.bind_target(
                ctx.store.path(),
                ctx.store.is_custom_path(),
                job.environment,
            )?;
        }
        if let Some(existing) = state
            .pending_builds
            .iter()
            .find(|e| e.matches_active(&job))
            .cloned()
        {
            if existing.job_id.is_none() {
                return Err(missing_job_id_error(&existing));
            }
            (lock, existing, true)
        } else if !state.pending_builds.is_empty() {
            return Err(CliError::Argument(format!(
                "refusing build: {} pending",
                state.pending_builds.len()
            )));
        } else {
            state.upsert_pending_build(job.clone());
            save_verified_state(ctx, &state, lock.as_ref()).await?;
            (lock, job, false)
        }
    };
    let release_id = drive_to_completion(ctx, submission_lock, &mut active_job).await?;
    render_build_report(
        &BuildReport {
            job: active_job,
            dry_run: false,
            release_id: Some(release_id),
            resumed_existing,
        },
        json_output,
    )
}

impl AdminClient {
    pub(super) async fn upgrade_build_command(
        &self,
        args: RuntimeUpgradeBuildArgs,
    ) -> Result<String, CliError> {
        let need_j = !args.settle_pending && !args.clear_pending;
        let job = need_j
            .then(|| PendingBuildJob::from_args(&args))
            .transpose()?;
        let deadline = Instant::now().checked_add(args.timeout).ok_or_else(|| {
            CliError::Argument(format!("--timeout {:?} exceeds clock range", args.timeout))
        })?;
        let (dry_run, json_output) = (args.common.dry_run, args.common.json);
        let (status, body) =
            send_before_deadline(self, self.http.get(self.admin_url("/cluster")), deadline).await?;
        if !(200..300).contains(&status) {
            return Err(api_error(status, body));
        }
        let mut store = UpgradeStateStore::new(
            args.common.state_file.as_deref(),
            decode(&body, "cluster")?,
            dry_run,
        )?;
        store.hold_lock_no_drill()?;
        let ctx = BuildRunnerContext {
            client: self,
            store: &store,
            deadline,
            poll_interval: args.common.poll_interval,
            dry_run,
        };
        if args.settle_pending {
            let (settled_jobs, completed_by_key) = settle_pending_builds(&ctx).await?;
            let bound_ids: Vec<Uuid> = completed_by_key.into_values().map(|(_, id)| id).collect();
            let count = bound_ids.len();
            return render_guard_result(
                json_output,
                dry_run,
                json!({ "settled_jobs": settled_jobs, "bound_release_ids": bound_ids }),
                format!("settled {settled_jobs} pending build job(s) (bound_releases={count})"),
            );
        }
        if args.clear_pending {
            let (cleared, unverified) = clear_pending_builds(&ctx, args.force).await?;
            let summary = if dry_run && unverified > 0 {
                format!(
                    "would clear {cleared} pending build record(s) ({unverified} unverified without reservation probe)"
                )
            } else {
                format!("cleared {cleared} pending build record(s)")
            };
            return render_guard_result(
                json_output,
                dry_run,
                json!({
                    "cleared_pending_builds": cleared,
                    "unverified_pending_builds": unverified,
                }),
                summary,
            );
        }
        run_build(&ctx, job.expect("validated"), json_output).await
    }
}
