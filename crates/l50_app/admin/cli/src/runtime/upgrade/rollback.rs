//! `space-admin-cli runtime upgrade rollback`: abort unfinished campaigns and
//! restore saved runtime environment policy, template tags, and warm-pool
//! configs/policies from the local `0600` rollback state file.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
};

use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_template_model::TemplateTag;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::json;
use uuid::Uuid;

use super::{
    StateFileError, UpgradePolicy, UpgradeState, UpgradeStateStore, decode,
    records::{SavedWarmPoolPolicy, WireWarmPoolPolicy},
    render_output, runtime_environments_url,
    state::StateFileLock,
};
use crate::{
    admin_client::{
        ADMIN_API_PREFIX, AdminClient, CliError, WarmPoolConfigResponse, warm_pool_retire_url,
        warm_pools_url,
    },
    cli::RuntimeCampaignKindArg,
    runtime::{POLICY_CHECK, with_query},
};

mod plan;
mod pools;
mod report;
use plan::{
    CampaignScope, CandidatePoolScope, PolicyOperation, PolicyPlan, WireCampaignPage,
    WireTemplateRelease, classify_template_campaign_scope, extract_twin_original_id,
    plan_campaigns, plan_candidate_pool_fences, plan_policy_restore, plan_template_tags,
    plan_warm_pool_policies, validate_reason, validate_state_tags,
};
use pools::{
    active_autoscale_digests, clear_retired_inferred_candidates, plan_warm_pools,
    record_inferred_candidates, verify_no_twin_reenable_hazard,
};
use report::{
    PolicyRollbackReport, PolicyStepReport, RetentionTagTouchEntry, RollbackOutcome,
    RollbackReport, TagRollbackEntry, WireCampaign, render_rollback_report,
    unsupported_retire_error,
};

#[derive(clap::Args)]
pub(crate) struct RuntimeUpgradeRollbackArgs {
    /// Target environment being rolled back from (defaults to `target_environment` in state file).
    #[arg(long, value_name = "ENVIRONMENT")]
    pub(crate) target: Option<EnvironmentReference>,
    /// Replacement cluster default when saved `baseline_policy` had no `default_environment_ref`.
    #[arg(long = "default", value_name = "ENVIRONMENT")]
    pub(crate) default_environment: Option<EnvironmentReference>,
    /// Additional campaign ID(s) to abort alongside state-file and `--target` campaigns.
    #[arg(long = "abort-campaign", value_name = "ID")]
    pub(crate) abort_campaigns: Vec<Uuid>,
    /// Forward `strand: true` on policy writes that block, retire memory, or cross retired memory.
    #[arg(long)]
    pub(crate) strand: bool,
    /// Audit reason recorded on campaign aborts and policy writes.
    #[arg(long, default_value = "runtime upgrade rollback")]
    pub(crate) reason: String,
    /// Override the local rollback state file path (`$XDG_STATE_HOME/space-admin-cli/...`).
    #[arg(long, value_name = "FILE")]
    pub(crate) state_file: Option<PathBuf>,
    /// Inspect live cluster state and preview planned rollback actions without mutating.
    #[arg(long)]
    pub(crate) dry_run: bool,
    /// Emit structured JSON instead of a formatted report.
    #[arg(long)]
    pub(crate) json: bool,
}

const CAMPAIGN_CHECK: &str = "runtime campaign list";
pub(super) const ROLLBACK_CHECK: &str = "runtime upgrade rollback --dry-run";
pub(super) const WARM_POOL_CHECK: &str = "warm-pool list";

#[derive(Debug, Deserialize)]
struct AbortCampaignResponse {
    draining: u64,
}

#[derive(Debug, Deserialize)]
struct PolicyGenerationResponse {
    generation: u64,
}

impl AdminClient {
    pub(super) async fn upgrade_rollback_command(
        &self,
        args: RuntimeUpgradeRollbackArgs,
    ) -> Result<String, CliError> {
        validate_reason(&args.reason)?;
        let cluster = self.fetch_cluster_identity().await?;
        let store =
            UpgradeStateStore::new(args.state_file.as_deref(), cluster.clone(), args.dry_run)?;
        let state_file = store.path().display().to_string();
        let Some((mut state, state_lock)) = store.load_locked()? else {
            return Err(CliError::Argument(format!(
                "no rollback state file found at {state_file}; run `space-admin-cli runtime upgrade state --capture` before rolling back"
            )));
        };
        validate_state_tags(&state)?;
        // Precedence: `state.target_environment` wins when bound and refuses a
        // conflicting `--target`; otherwise `--target` supplies the target.
        let target_environment = match (state.target_environment, args.target) {
            (Some(recorded), Some(requested)) if recorded != requested => {
                return Err(StateFileError::TargetMismatch {
                    path: store.path().to_path_buf(),
                    custom_path: store.is_custom_path(),
                    recorded,
                    requested,
                }
                .into());
            }
            (Some(recorded), _) => Some(recorded),
            (None, explicit) => explicit,
        };
        if let Some(req_def) = args.default_environment {
            if target_environment == Some(req_def) {
                return Err(CliError::Argument(format!(
                    "--default {req_def} cannot match rollback --target {req_def}"
                )));
            }
            let Some(baseline) = &state.baseline_policy else {
                return Err(CliError::Argument(
                    "--default requires a saved baseline_policy in the rollback state file".into(),
                ));
            };
            if let Some(saved_def) = baseline.default_environment_ref {
                return Err(CliError::Argument(format!(
                    "--default {req_def} is not allowed when baseline policy already has default_environment_ref {saved_def}"
                )));
            }
        }
        let mut warnings = Vec::new();
        state.collect_state_warnings(&mut warnings);
        let all_campaigns = self.fetch_campaigns().await?;
        let has_pool_work = state.has_warm_pool_work();
        let need_live_policy = state.baseline_policy.is_some() || target_environment.is_some();
        let live_policy = if need_live_policy {
            Some(self.fetch_upgrade_policy().await?)
        } else {
            None
        };
        let live_default_is_target = target_environment.is_some()
            && live_policy
                .as_ref()
                .is_some_and(|p| p.default_environment_ref == target_environment);
        if state.baseline_policy.is_none()
            && has_pool_work
            && live_default_is_target
            && let Some(target) = target_environment
        {
            return Err(CliError::Argument(format!(
                "cluster default_environment_ref is still {target} while baseline_policy is missing; revert the default before restoring warm pools so original upserts do not re-enable {target} twins"
            )));
        }
        let policy_plan = match (&state.baseline_policy, &live_policy) {
            (Some(baseline), Some(live)) => Some(plan_policy_restore(
                baseline,
                live,
                target_environment,
                args.default_environment,
                args.strand,
                &mut warnings,
            )?),
            _ => None,
        };
        let blocking_envs = policy_plan
            .as_ref()
            .map_or_else(BTreeSet::new, PolicyPlan::blocking_envs);
        let retiring_mem_envs = policy_plan
            .as_ref()
            .map_or_else(BTreeSet::new, PolicyPlan::retiring_memory_envs);
        let campaigns = self
            .resolve_rollback_campaigns(
                &all_campaigns,
                target_environment,
                &blocking_envs,
                &retiring_mem_envs,
                &state.campaign_ids,
                &args.abort_campaigns,
            )
            .await?;
        let camp_scope = classify_template_campaign_scope(
            target_environment,
            &all_campaigns,
            live_policy.as_ref(),
            policy_plan.as_ref(),
        );
        let effective_policies = state.effective_warm_pool_policies();
        let sweep_target_pools = target_environment.is_some_and(|t| blocking_envs.contains(&t));
        let has_tag_or_rel_state = !state.saved_template_tags.is_empty()
            || !state.temporary_template_tags.is_empty()
            || state.has_recorded_releases();
        let releases: Vec<WireTemplateRelease> =
            if has_tag_or_rel_state || sweep_target_pools || state.has_pool_state() {
                self.get_admin_json("/template-releases", "template releases")
                    .await?
            } else {
                Vec::new()
            };
        let (template_tags, temporary_template_tags) =
            if !state.saved_template_tags.is_empty() || !state.temporary_template_tags.is_empty() {
                plan_template_tags(
                    &state.saved_template_tags,
                    &state.temporary_template_tags,
                    &releases,
                    &mut warnings,
                )?
            } else {
                (Vec::new(), Vec::new())
            };
        let live_pools: Option<Vec<WarmPoolConfigResponse>> = if state.has_pool_state() {
            Some(self.get_admin_json("/warm-pools", "warm pools").await?)
        } else if sweep_target_pools || has_tag_or_rel_state {
            self.fetch_optional("/warm-pools", "warm pools").await?
        } else {
            None
        };
        let pools_supported = live_pools.is_some();
        let (scope, (mut disabled_warm_pools, warm_pools)) = match &live_pools {
            Some(pools) => {
                let sc = CandidatePoolScope::from_releases(
                    &state,
                    target_environment,
                    camp_scope,
                    pools,
                    &releases,
                );
                let planned =
                    plan_warm_pools(&state, &sc, &effective_policies, pools, &mut warnings);
                let policy_only = camp_scope.allow_unrecorded_twin_digest
                    && state.saved_template_tags.is_empty()
                    && !state.has_recorded_releases();
                for p in pools.iter().filter(|p| {
                    policy_only
                        && p.enabled
                        && !sc.release_ids.contains(&p.template_release_id)
                        && releases
                            .iter()
                            .any(|r| r.id == p.template_release_id && r.tags.is_empty())
                }) {
                    warnings.push(format!(
                        "enabled untagged pool {} on release {} could not be attributed to target from a policy-only capture; verify and retire manually if it is a candidate twin",
                        p.id, p.template_release_id
                    ));
                }
                (sc, planned)
            }
            None => (CandidatePoolScope::default(), (Vec::new(), Vec::new())),
        };
        if let Some(pools) = &live_pools {
            verify_no_twin_reenable_hazard(
                &state,
                target_environment,
                live_policy.as_ref(),
                policy_plan.as_ref(),
                &scope,
                &releases,
                pools,
                &warm_pools,
            )?;
        }
        let live_policies: Vec<WireWarmPoolPolicy> = if !effective_policies.is_empty() {
            self.get_admin_json("/warm-pool-policies", "warm-pool policies")
                .await?
        } else if pools_supported && !scope.non_twin_release_ids.is_empty() {
            self.fetch_optional("/warm-pool-policies", "warm-pool policies")
                .await?
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        let warm_pool_policies = if !effective_policies.is_empty() {
            plan_warm_pool_policies(&effective_policies, &live_policies)
        } else {
            Vec::new()
        };
        let candidate_pool_fences = match &live_pools {
            Some(pools) => {
                let planned_retire_ids: BTreeSet<Uuid> =
                    disabled_warm_pools.iter().map(|d| d.id).collect();
                let standalone = releases
                    .iter()
                    .filter(|r| scope.standalone_release_ids.contains(&r.id))
                    .map(|r| (r.id, &r.template_name));
                plan_candidate_pool_fences(
                    scope.allow_candidate_fences,
                    standalone,
                    pools,
                    &planned_retire_ids,
                    &effective_policies,
                    &live_policies,
                )
            }
            None => Vec::new(),
        };
        let planned_campaigns = plan_campaigns(campaigns);
        let may_retire_pools = pools_supported
            && (disabled_warm_pools
                .iter()
                .any(|e| e.outcome == RollbackOutcome::Planned)
                || (!args.dry_run
                    && (planned_campaigns
                        .iter()
                        .any(|c| c.outcome == RollbackOutcome::Planned)
                        || live_default_is_target
                        || warm_pool_policies
                            .iter()
                            .any(|p| !p.defer_until_fenced && p.upsert.is_some()))));
        if may_retire_pools && !self.verify_retire_endpoint(args.dry_run).await? {
            for entry in &mut disabled_warm_pools {
                if entry.outcome == RollbackOutcome::Planned {
                    entry.outcome = RollbackOutcome::Unverified;
                }
            }
            warnings.push(format!(
                "could not verify POST {ADMIN_API_PREFIX}/warm-pools/{{id}}:retire support in --dry-run (405 response omitted Allow header)"
            ));
        }
        // Re-confirm cluster identity after the read sweep so a mid-run
        // localhost port-forward switch fails closed before any write runs.
        let confirm = self.fetch_cluster_identity().await?;
        if confirm.id != cluster.id {
            return Err(confirm
                .mismatch(store.path(), cluster.id, Some(cluster.name))
                .into());
        }
        let mut report = RollbackReport {
            dry_run: args.dry_run,
            complete: true,
            cluster_id: cluster.id,
            cluster_name: cluster.name,
            state_file,
            target_environment,
            campaigns: planned_campaigns,
            policy: policy_plan.as_ref().map(PolicyPlan::dry_run_report),
            template_tags,
            temporary_template_tags,
            retention_tag_touches: Vec::new(),
            disabled_warm_pools,
            candidate_pool_fences,
            warm_pools,
            warm_pool_policies,
            warnings,
        };
        if args.dry_run {
            if let Some(pools) = &live_pools {
                let active_autoscale = active_autoscale_digests(&state, &releases, pools);
                let _ = report.prepare_incumbent_retention_plan(
                    (&scope.non_twin_release_ids, &scope.release_ids),
                    &releases,
                    &effective_policies,
                    &live_policies,
                    &active_autoscale,
                    false,
                );
            }
        } else {
            let fence_ctx = (
                releases,
                live_pools.unwrap_or_default(),
                effective_policies,
                live_policies,
                scope,
                live_policy,
            );
            self.execute_rollback(
                &mut report,
                policy_plan.as_ref(),
                (&store, state_lock.as_ref(), &mut state),
                (live_default_is_target, pools_supported, camp_scope),
                fence_ctx,
                &args.reason,
            )
            .await?;
        }
        drop(state_lock);
        let complete = report.refresh_completeness();
        let output = render_output(&report, args.json, render_rollback_report)?;
        if !args.dry_run && !complete {
            return Err(CliError::Preflight {
                output,
                summary: "rollback incomplete: blocked or conflicting items remain".into(),
            });
        }
        Ok(output)
    }

    pub(super) async fn get_admin_json<T: DeserializeOwned>(
        &self,
        suffix: &str,
        what: &str,
    ) -> Result<T, CliError> {
        let url = format!("{}{ADMIN_API_PREFIX}{suffix}", self.base_url);
        decode(&self.send(self.http.get(url)).await?, what)
    }

    async fn fetch_optional<T: DeserializeOwned>(
        &self,
        suffix: &str,
        what: &str,
    ) -> Result<Option<T>, CliError> {
        match self.get_admin_json(suffix, what).await {
            Ok(v) => Ok(Some(v)),
            Err(CliError::Api { status: 501, .. }) => Ok(None),
            Err(other) => Err(other),
        }
    }

    async fn fetch_campaigns(&self) -> Result<Vec<WireCampaign>, CliError> {
        let base = format!(
            "{}{ADMIN_API_PREFIX}/runtime-upgrade-campaigns",
            self.base_url
        );
        let pages = self
            .fetch_pages::<WireCampaignPage>(
                |after| with_query(base.clone(), &[("after", after.map(|id| id.to_string()))]),
                None,
                true,
                "campaigns",
            )
            .await?;
        Ok(pages.into_iter().flat_map(|(_, p)| p.campaigns).collect())
    }

    async fn resolve_rollback_campaigns(
        &self,
        all_campaigns: &[WireCampaign],
        effective_target: Option<EnvironmentReference>,
        blocking_envs: &BTreeSet<EnvironmentReference>,
        retiring_mem_envs: &BTreeSet<EnvironmentReference>,
        state_campaign_ids: &[Uuid],
        explicit_ids: &[Uuid],
    ) -> Result<Vec<WireCampaign>, CliError> {
        let covered: BTreeSet<Uuid> = state_campaign_ids
            .iter()
            .chain(explicit_ids)
            .copied()
            .collect();
        if effective_target.is_none()
            && let Some(uncovered) = all_campaigns
                .iter()
                .find(|c| !c.phase.is_finished() && !covered.contains(&c.id))
        {
            return Err(CliError::Argument(format!(
                "rollback state file has no bound target_environment while unfinished campaign {} (-> {}) is active; pass --target <ENVIRONMENT> or --abort-campaign {}",
                uncovered.id, uncovered.to_environment_ref, uncovered.id
            )));
        }
        let by_id: BTreeMap<Uuid, &WireCampaign> =
            all_campaigns.iter().map(|c| (c.id, c)).collect();
        let mut seen = BTreeSet::new();
        let mut resolved = Vec::new();
        for &id in state_campaign_ids.iter().chain(explicit_ids) {
            if !seen.insert(id) {
                continue;
            }
            if let Some(&live) = by_id.get(&id) {
                resolved.push(live.clone());
            } else {
                resolved.push(
                    self.get_admin_json(&format!("/runtime-upgrade-campaigns/{id}"), "campaign")
                        .await?,
                );
            }
        }
        for live in all_campaigns.iter().filter(|c| !c.phase.is_finished()) {
            let touches_target = effective_target
                .is_some_and(|t| live.to_environment_ref == t || live.from_environment_ref == t);
            let blocks_policy = (live.kind == RuntimeCampaignKindArg::Templates
                && blocking_envs.contains(&live.from_environment_ref))
                || (live.kind == RuntimeCampaignKindArg::SandboxMemoryDrops
                    && retiring_mem_envs.contains(&live.from_environment_ref));
            if (touches_target || blocks_policy) && seen.insert(live.id) {
                resolved.push(live.clone());
            }
        }
        Ok(resolved)
    }
}

type RollbackScan = (
    Vec<WireTemplateRelease>,
    Vec<WarmPoolConfigResponse>,
    Vec<SavedWarmPoolPolicy>,
    Vec<WireWarmPoolPolicy>,
    CandidatePoolScope,
    Option<UpgradePolicy>,
);

impl AdminClient {
    async fn execute_rollback(
        &self,
        report: &mut RollbackReport,
        policy_plan: Option<&PolicyPlan>,
        (store, state_lock, state): (
            &UpgradeStateStore,
            Option<&StateFileLock>,
            &mut UpgradeState,
        ),
        (live_default_is_target, pools_supported, camp_scope): (bool, bool, CampaignScope),
        (
            mut releases,
            mut live_pools,
            effective_policies,
            mut live_policies,
            mut scope,
            live_policy,
        ): RollbackScan,
        reason: &str,
    ) -> Result<(), CliError> {
        let initial_non_twin_ids = scope.non_twin_release_ids.clone();
        let initial_active_autoscale = active_autoscale_digests(state, &releases, &live_pools);
        let had_unfinished_campaigns = report
            .campaigns
            .iter()
            .any(|c| c.outcome == RollbackOutcome::Planned);
        for entry in &mut report.campaigns {
            if entry.outcome == RollbackOutcome::Planned {
                match self
                    .abort_campaign_idempotent(entry.campaign.id, reason)
                    .await?
                {
                    Some(draining) => {
                        entry.outcome = RollbackOutcome::Applied;
                        entry.draining_items = Some(draining);
                    }
                    None => entry.outcome = RollbackOutcome::Unchanged,
                }
            }
        }
        let mut current_gen = policy_plan.map(|p| p.initial_live_generation);
        let mut policy_steps = Vec::new();
        if let (Some(plan), Some(generation)) = (policy_plan, current_gen.as_mut()) {
            self.apply_policy_ops(&plan.pre_tag_ops, reason, generation, &mut policy_steps)
                .await?;
        }
        // Persist discovered candidate pool IDs before moving tags so a retry
        // after a partial failure still retires them; remove them once retired.
        record_inferred_candidates(store, state_lock, state, &report.disabled_warm_pools)?;
        for entry in &mut report.template_tags {
            if entry.outcome == RollbackOutcome::Planned {
                entry.saved.release_id = self
                    .promote_template_tag(
                        entry.saved.release_id,
                        &entry.saved.tag,
                        entry.previous_release_id,
                    )
                    .await?;
                entry.outcome = RollbackOutcome::Applied;
            }
        }
        self.delete_planned_temp_tags(&mut report.temporary_template_tags, |rel_id| {
            !pools_supported || scope.release_ids.contains(&rel_id)
        })
        .await?;
        // Apply disabling or retain-shrinking warm-pool policy restores before
        // retiring candidate pools so an autoscaler tick cannot re-enable a
        // retired candidate pool before `post_pool_disable_ops` blocks the
        // target; defer enabling or retain-widening policy restores until after
        // the target is fenced.
        let applied_early_policy = self
            .apply_warm_pool_policies(&mut report.warm_pool_policies, true)
            .await?;
        // Re-scan candidate pools after campaigns abort and `pre_tag_ops` move
        // the cluster default off the target (`TemplateDriver::commit_twin`
        // fences on the default under share lock).
        let need_pool_rescan =
            had_unfinished_campaigns || live_default_is_target || applied_early_policy;
        if need_pool_rescan && pools_supported {
            releases = self
                .get_admin_json("/template-releases", "template releases")
                .await?;
            live_pools = self.get_admin_json("/warm-pools", "warm pools").await?;
            scope = CandidatePoolScope::from_releases(
                state,
                report.target_environment,
                camp_scope,
                &live_pools,
                &releases,
            );
            if !scope.non_twin_release_ids.is_empty() && live_policies.is_empty() {
                live_policies = self
                    .fetch_optional("/warm-pool-policies", "warm-pool policies")
                    .await?
                    .unwrap_or_default();
            }
            let mut rescan_warnings = Vec::new();
            let (fresh_disabled, fresh_warm_pools) = plan_warm_pools(
                state,
                &scope,
                &effective_policies,
                &live_pools,
                &mut rescan_warnings,
            );
            report.warm_pools = fresh_warm_pools;
            verify_no_twin_reenable_hazard(
                state,
                report.target_environment,
                live_policy.as_ref(),
                policy_plan,
                &scope,
                &releases,
                &live_pools,
                &report.warm_pools,
            )?;
            for w in rescan_warnings {
                report.push_warning(w);
            }
            for item in fresh_disabled {
                if item.outcome == RollbackOutcome::Planned {
                    if let Some(existing) = report
                        .disabled_warm_pools
                        .iter_mut()
                        .find(|e| e.id == item.id)
                    {
                        existing.outcome = RollbackOutcome::Planned;
                        if existing.template_name.is_none() {
                            existing.template_name = item.template_name;
                        }
                    } else {
                        report.disabled_warm_pools.push(item);
                    }
                }
            }
            record_inferred_candidates(store, state_lock, state, &report.disabled_warm_pools)?;
            self.delete_planned_temp_tags(&mut report.temporary_template_tags, |rel_id| {
                scope.release_ids.contains(&rel_id)
            })
            .await?;
        }
        let mut retired_ids = BTreeSet::new();
        for entry in &mut report.disabled_warm_pools {
            if entry.outcome == RollbackOutcome::Planned {
                let url = warm_pool_retire_url(&self.base_url, entry.id);
                entry.outcome = match self
                    .send_write(self.http.post(url), None, WARM_POOL_CHECK)
                    .await
                {
                    Ok(_) => {
                        retired_ids.insert(entry.id);
                        RollbackOutcome::Applied
                    }
                    Err(CliError::Api { status: 404, .. }) => RollbackOutcome::Unchanged,
                    Err(CliError::Api { status: 405, .. }) => {
                        return Err(unsupported_retire_error("HTTP 405"));
                    }
                    Err(other) => return Err(other),
                };
            }
        }
        clear_retired_inferred_candidates(store, state_lock, state, &report.disabled_warm_pools)?;
        // Fence standalone candidate releases with `0`-slot manual configs
        // before blocking the target so an autoscaler tick cannot re-enable a
        // retired candidate pool before `post_pool_disable_ops` runs.
        if pools_supported {
            let standalone = releases
                .iter()
                .filter(|r| scope.standalone_release_ids.contains(&r.id))
                .map(|r| (r.id, &r.template_name));
            report.candidate_pool_fences = plan_candidate_pool_fences(
                scope.allow_candidate_fences,
                standalone,
                &live_pools,
                &retired_ids,
                &effective_policies,
                &live_policies,
            );
            let pools_url = warm_pools_url(&self.base_url);
            for entry in &mut report.candidate_pool_fences {
                if let Some(body) = entry.upsert.take() {
                    self.send_write(self.http.put(&pools_url).json(&body), None, WARM_POOL_CHECK)
                        .await?;
                    entry.outcome = RollbackOutcome::Applied;
                }
            }
        }
        if let Some(plan) = policy_plan {
            let mut generation = current_gen.unwrap_or(plan.initial_live_generation);
            self.apply_policy_ops(
                &plan.post_pool_disable_ops,
                reason,
                &mut generation,
                &mut policy_steps,
            )
            .await?;
            report.policy = Some(PolicyRollbackReport {
                baseline_generation: plan.baseline_generation,
                initial_live_generation: plan.initial_live_generation,
                final_generation: generation,
                restored_default_environment_ref: plan.restored_default,
                outcome: if policy_steps.is_empty() {
                    RollbackOutcome::Unchanged
                } else {
                    RollbackOutcome::Applied
                },
                steps: policy_steps,
            });
        }
        if pools_supported {
            let mut active_autoscale = active_autoscale_digests(state, &releases, &live_pools);
            active_autoscale.extend(initial_active_autoscale);
            let force_re_touch = !scope.non_twin_release_ids.is_subset(&initial_non_twin_ids);
            let mut protected = report.prepare_incumbent_retention_plan(
                (&scope.non_twin_release_ids, &scope.release_ids),
                &releases,
                &effective_policies,
                &live_policies,
                &active_autoscale,
                force_re_touch,
            );
            let mut failed_digests = BTreeSet::new();
            for touch in &mut report.retention_tag_touches {
                match self
                    .promote_template_tag(touch.release_id, &touch.tag, Some(touch.release_id))
                    .await
                {
                    Ok(_) => touch.outcome = RollbackOutcome::Applied,
                    Err(CliError::Api { status: 412, .. }) => {
                        touch.outcome = RollbackOutcome::Conflict;
                        failed_digests.insert(touch.digest_key.clone());
                    }
                    Err(other) => return Err(other),
                }
            }
            let mut recovered = BTreeSet::new();
            for (key, rel_id, tag) in report.preserve_guards_after_touch_conflict(
                &scope.release_ids,
                &releases,
                &failed_digests,
            ) {
                match self.promote_template_tag(rel_id, &tag, Some(rel_id)).await {
                    Ok(_) => {
                        recovered.insert(key.clone());
                        for t in &mut report.retention_tag_touches {
                            if t.digest_key == key && t.outcome == RollbackOutcome::Conflict {
                                t.outcome = RollbackOutcome::Unchanged;
                            }
                        }
                        report.retention_tag_touches.push(RetentionTagTouchEntry {
                            template_name: key.0.clone(),
                            tag,
                            release_id: rel_id,
                            outcome: RollbackOutcome::Applied,
                            digest_key: key,
                        });
                    }
                    Err(CliError::Api { status: 412, .. }) => {}
                    Err(other) => return Err(other),
                }
            }
            for unrecovered in failed_digests.difference(&recovered) {
                protected.remove(unrecovered);
            }
            if !failed_digests.is_subset(&recovered) {
                report.block_unprotected_retention_policies(
                    &scope.non_twin_release_ids,
                    &scope.release_ids,
                    &releases,
                    &protected,
                );
            }
        }
        self.apply_warm_pool_policies(&mut report.warm_pool_policies, false)
            .await?;
        self.delete_planned_temp_tags(&mut report.temporary_template_tags, |_| true)
            .await?;
        // Upserting a digest original propagates its spec onto its active twin
        // (`upsert_pool_config`), whereas a twin's own upsert touches only its
        // config. Refresh when multiple saved pools share a template.
        let upserted = self
            .sync_saved_warm_pools(&mut report.warm_pools, &mut report.warnings, false)
            .await?;
        if upserted.iter().any(|tpl| {
            report
                .warm_pools
                .iter()
                .filter(|e| &e.saved.template_name == tpl)
                .count()
                > 1
        }) {
            let _ = self
                .sync_saved_warm_pools(&mut report.warm_pools, &mut report.warnings, true)
                .await?;
        }
        Ok(())
    }

    async fn apply_policy_ops(
        &self,
        ops: &[PolicyOperation],
        reason: &str,
        generation: &mut u64,
        steps: &mut Vec<PolicyStepReport>,
    ) -> Result<(), CliError> {
        for op in ops {
            *generation = self.apply_policy_operation(op, reason, *generation).await?;
            steps.push(op.to_report_step(RollbackOutcome::Applied, *generation));
        }
        Ok(())
    }

    async fn abort_campaign_idempotent(
        &self,
        id: Uuid,
        reason: &str,
    ) -> Result<Option<u64>, CliError> {
        let url = format!(
            "{}{ADMIN_API_PREFIX}/runtime-upgrade-campaigns/{id}:abort",
            self.base_url
        );
        let req = self.http.post(url).json(&json!({ "reason": reason }));
        match self.send_write(req, None, CAMPAIGN_CHECK).await {
            Ok(body) => Ok(Some(
                decode::<AbortCampaignResponse>(&body, "campaign abort")?.draining,
            )),
            Err(CliError::Api { status: 409, body }) => {
                let latest: WireCampaign = self
                    .get_admin_json(&format!("/runtime-upgrade-campaigns/{id}"), "campaign")
                    .await?;
                if latest.phase.is_finished() {
                    Ok(None)
                } else {
                    Err(CliError::Api { status: 409, body })
                }
            }
            Err(other) => Err(other),
        }
    }

    async fn apply_policy_operation(
        &self,
        op: &PolicyOperation,
        reason: &str,
        expected_generation: u64,
    ) -> Result<u64, CliError> {
        let (suffix, payload) = match *op {
            PolicyOperation::State(env, state, strand) => (
                format!("/{env}/state"),
                json!({ "state": state.as_str(), "reason": reason, "strand": strand }),
            ),
            PolicyOperation::Memory(env, retire, strand) => {
                let action = if retire { "retire" } else { "unretire" };
                (
                    format!("/{env}/memory"),
                    json!({ "action": action, "reason": reason, "strand": strand }),
                )
            }
            PolicyOperation::Default(env, strand) => (
                "/default".to_string(),
                json!({ "environment_ref": env.to_string(), "reason": reason, "strand": strand }),
            ),
        };
        let url = runtime_environments_url(&self.base_url, &suffix);
        let req = self.http.put(url).json(&payload);
        let body = self
            .send_write(req, Some(expected_generation), POLICY_CHECK)
            .await?;
        Ok(decode::<PolicyGenerationResponse>(&body, "runtime policy write")?.generation)
    }

    async fn promote_template_tag(
        &self,
        release_id: Uuid,
        tag: &TemplateTag,
        expected_current_release_id: Option<Uuid>,
    ) -> Result<Uuid, CliError> {
        let put_tag = |id: Uuid| {
            let url = format!(
                "{}{ADMIN_API_PREFIX}/template-releases/{id}/tag",
                self.base_url
            );
            self.http.put(url).json(&json!({
                "tag": tag.as_str(),
                "expected_current_release_id": expected_current_release_id,
            }))
        };
        match self
            .send_write(put_tag(release_id), None, ROLLBACK_CHECK)
            .await
        {
            Ok(_) => Ok(release_id),
            Err(CliError::Api { status: 409, body }) => {
                let Some(original_id) = extract_twin_original_id(&body) else {
                    return Err(CliError::Api { status: 409, body });
                };
                self.send_write(put_tag(original_id), None, ROLLBACK_CHECK)
                    .await?;
                Ok(original_id)
            }
            Err(other) => Err(other),
        }
    }

    async fn delete_planned_temp_tags(
        &self,
        entries: &mut [TagRollbackEntry],
        allow: impl Fn(Uuid) -> bool,
    ) -> Result<(), CliError> {
        for entry in entries {
            if entry.outcome == RollbackOutcome::Planned && allow(entry.saved.release_id) {
                let url = format!(
                    "{}{ADMIN_API_PREFIX}/template-releases/{}/tags/{}",
                    self.base_url,
                    entry.saved.release_id,
                    entry.saved.tag.as_str()
                );
                entry.outcome = match self
                    .send_write(self.http.delete(url), None, ROLLBACK_CHECK)
                    .await
                {
                    Ok(_) => RollbackOutcome::Applied,
                    Err(CliError::Api { status: 404, .. }) => RollbackOutcome::Unchanged,
                    Err(other) => return Err(other),
                };
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod plan_tests;
#[cfg(test)]
mod tests;
