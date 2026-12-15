//! `space-admin-cli runtime upgrade rollback`: abort campaigns and restore saved upgrade state.

use std::{collections::BTreeSet, path::PathBuf};

use pplx_space_execution_spec::EnvironmentReference;
use uuid::Uuid;

use super::{
    StateFileError, UpgradePolicy, UpgradeState, UpgradeStateStore,
    records::{SavedWarmPoolPolicy, WireWarmPoolPolicy},
    render_output,
    state::StateFileLock,
};
use crate::admin_client::{
    ADMIN_API_PREFIX, AdminClient, CliError, WarmPoolConfigResponse, warm_pool_retire_url,
    warm_pools_url,
};

mod ops;
mod plan;
mod pools;
mod report;
use ops::{
    build_fences, reconcile_unchanged_temp_tags, reject_blocked_env_reopen,
    warn_policy_only_untagged_pools,
};
use plan::{
    CampaignScope, CandidatePoolScope, PolicyPlan, WireTemplateRelease,
    classify_template_campaign_scope, plan_campaigns, plan_policy_restore, plan_template_tags,
    plan_warm_pool_policies, validate_reason, validate_state_tags,
};
use pools::{
    TwinReenablePolicy, active_autoscale_digests, clear_inferred_candidate,
    clear_retired_inferred_candidates, plan_warm_pools, record_conflicted_candidate,
    record_inferred_candidates, verify_no_twin_reenable_hazard,
};
use report::{
    CampaignPhase, DisabledWarmPoolEntry, PolicyRollbackReport, RetentionTagTouchEntry,
    RollbackOutcome::{self, Applied, Blocked, Conflict, Planned, Unchanged},
    RollbackReport, render_rollback_report, unsupported_retire_error,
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

pub(super) const ROLLBACK_CHECK: &str = "runtime upgrade rollback --dry-run";
pub(super) const WARM_POOL_CHECK: &str = "warm-pool list";

type RollbackScan = (
    Vec<WireTemplateRelease>,
    Vec<WarmPoolConfigResponse>,
    Vec<SavedWarmPoolPolicy>,
    Vec<WireWarmPoolPolicy>,
    CandidatePoolScope,
    Option<UpgradePolicy>,
);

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
        // `state.target_environment` wins when bound and rejects a conflicting `--target`.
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
        if args.default_environment.is_some() && state.baseline_policy.is_none() {
            return Err(CliError::Argument(
                "--default requires a saved baseline_policy in the rollback state file".into(),
            ));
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
        reject_blocked_env_reopen(live_policy.as_ref(), policy_plan.as_ref())?;
        let (blocking_envs, retiring_mem_envs) =
            policy_plan.as_ref().map_or_else(Default::default, |p| {
                (p.blocking_envs(), p.retiring_memory_envs())
            });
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
                warn_policy_only_untagged_pools(
                    &state,
                    camp_scope,
                    &sc,
                    &releases,
                    pools,
                    &mut warnings,
                );
                (sc, planned)
            }
            None => (CandidatePoolScope::default(), (Vec::new(), Vec::new())),
        };
        if live_pools.is_some() {
            verify_no_twin_reenable_hazard(
                &state,
                TwinReenablePolicy {
                    target_environment,
                    live_policy: live_policy.as_ref(),
                    policy_plan: policy_plan.as_ref(),
                },
                &scope,
                &releases,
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
        let warm_pool_policies = if effective_policies.is_empty() {
            Vec::new()
        } else {
            plan_warm_pool_policies(&effective_policies, &live_policies)
        };
        let candidate_pool_fences = live_pools.as_deref().map_or_else(Vec::new, |pools| {
            let ids = disabled_warm_pools
                .iter()
                .filter(|d| d.outcome != Conflict)
                .map(|d| d.id)
                .collect();
            let conflicted_shapes: BTreeSet<_> = disabled_warm_pools
                .iter()
                .filter(|d| d.outcome == Conflict)
                .filter_map(|d| pools.iter().find(|p| p.id == d.id))
                .map(|p| (p.template_release_id, p.vcpu, p.memory_mib))
                .collect();
            let mut fences = build_fences(
                &scope,
                &releases,
                pools,
                &ids,
                &effective_policies,
                &live_policies,
            );
            fences.retain(|f| {
                !conflicted_shapes.contains(&(f.template_release_id, f.vcpu, f.memory_mib))
            });
            fences
        });
        let planned_campaigns = plan_campaigns(campaigns);
        let may_retire_pools = pools_supported
            && (disabled_warm_pools.iter().any(|e| e.outcome == Planned)
                || (!args.dry_run
                    && (planned_campaigns.iter().any(|c| c.outcome == Planned)
                        || live_default_is_target
                        || warm_pool_policies
                            .iter()
                            .any(|p| !p.defer_until_fenced && p.upsert.is_some()))));
        if may_retire_pools && !self.verify_retire_endpoint(args.dry_run).await? {
            if !args.dry_run {
                return Err(unsupported_retire_error("could not verify :retire support"));
            }
            disabled_warm_pools
                .iter_mut()
                .filter(|e| e.outcome == Planned)
                .for_each(|e| e.outcome = RollbackOutcome::Unverified);
            warnings.push(format!("could not verify POST {ADMIN_API_PREFIX}/warm-pools/{{id}}:retire support in --dry-run (405 response omitted Allow header)"));
        }
        // Re-confirm cluster identity before any write runs.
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
        if let Some(pools) = &live_pools {
            let active_autoscale = active_autoscale_digests(&state, &releases, pools);
            if args.dry_run {
                let _ = report.prepare_incumbent_retention_plan(
                    (&scope.non_twin_release_ids, &scope.release_ids),
                    &releases,
                    &effective_policies,
                    &live_policies,
                    &active_autoscale,
                    false,
                );
            } else {
                let mut preview = report.clone();
                let _ = preview.prepare_incumbent_retention_plan(
                    (&scope.non_twin_release_ids, &scope.release_ids),
                    &releases,
                    &effective_policies,
                    &live_policies,
                    &active_autoscale,
                    false,
                );
                if !preview.refresh_completeness() {
                    report = preview;
                }
            }
        }
        if !args.dry_run && report.refresh_completeness() {
            let scan = (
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
                scan,
                &args.reason,
            )
            .await?;
        }
        drop(state_lock);
        let complete = report.refresh_completeness();
        let output = render_output(&report, args.json, render_rollback_report)?;
        if !args.dry_run && !complete {
            let summary = "rollback incomplete: blocked or conflicting items remain".into();
            return Err(CliError::Preflight { output, summary });
        }
        Ok(output)
    }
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
        let mut planned_pool_meta: std::collections::BTreeMap<Uuid, (String, _)> = live_pools
            .iter()
            .map(|p| (p.id, (p.updated_at.clone(), p.managed_by)))
            .collect();
        let had_unfinished_campaigns = report.campaigns.iter().any(|c| c.outcome == Planned);
        let restored_default = policy_plan
            .and_then(|p| p.restored_default)
            .or_else(|| live_policy.as_ref().and_then(|p| p.default_environment_ref));
        for entry in &mut report.campaigns {
            if entry.outcome == Planned {
                entry.draining_items = self
                    .abort_campaign_idempotent(entry.campaign.id, reason)
                    .await?;
                entry.outcome = if entry.draining_items.is_some() {
                    Applied
                } else {
                    Unchanged
                };
            }
            let dest_is_default = restored_default.is_some_and(|def| {
                Some(def) == report.target_environment || def == entry.campaign.to_environment_ref
            });
            if dest_is_default && entry.campaign.kind == "templates" {
                let mut draining = entry.draining_items.unwrap_or(0);
                if draining == 0
                    && entry.outcome == Unchanged
                    && entry.campaign.phase == CampaignPhase::Aborted
                {
                    let detail: Result<serde_json::Value, _> = self
                        .get_admin_json(
                            &format!("/runtime-campaigns/{}", entry.campaign.id),
                            "runtime campaign",
                        )
                        .await;
                    if let Ok(v) = detail {
                        draining = v
                            .get("items")
                            .and_then(|i| i.get("in_flight"))
                            .and_then(serde_json::Value::as_u64)
                            .unwrap_or(0);
                        if draining > 0 {
                            entry.draining_items = Some(draining);
                        }
                    }
                }
                if draining > 0 {
                    entry.outcome = Blocked;
                    let msg = format!(
                        "template campaign {} still has {draining} draining item(s) while cluster default remains on target; re-run rollback after draining completes so any late-committed pools are retired",
                        entry.campaign.id
                    );
                    if !report.warnings.contains(&msg) {
                        report.warnings.push(msg);
                    }
                }
            }
        }
        let mut current_gen = policy_plan.map(|p| p.initial_live_generation);
        let mut policy_steps = Vec::new();
        if let (Some(plan), Some(generation)) = (policy_plan, current_gen.as_mut()) {
            self.apply_policy_ops(&plan.pre_tag_ops, reason, generation, &mut policy_steps)
                .await?;
        }
        // Persist inferred candidate pool IDs before moving tags; remove once retired.
        record_inferred_candidates(
            store,
            state_lock,
            state,
            report.target_environment,
            &report.disabled_warm_pools,
        )?;
        for e in report
            .template_tags
            .iter_mut()
            .filter(|e| e.outcome == Planned)
        {
            e.saved.release_id = self
                .promote_template_tag(e.saved.release_id, &e.saved.tag, e.previous_release_id)
                .await?;
            e.outcome = Applied;
        }
        self.delete_planned_temp_tags(
            &mut report.temporary_template_tags,
            |rel_id| !pools_supported || scope.release_ids.contains(&rel_id),
            &mut report.warnings,
        )
        .await?;
        // Apply disabling policy restores before retiring candidate pools so an autoscaler tick
        // cannot re-enable a retired pool before `post_pool_disable_ops` blocks the target.
        let applied_early_policy = self
            .apply_warm_pool_policies(&mut report.warm_pool_policies, true)
            .await?;
        // Re-scan candidate pools after aborts and `pre_tag_ops` move the default off target.
        let need_pool_rescan =
            had_unfinished_campaigns || live_default_is_target || applied_early_policy;
        if need_pool_rescan && pools_supported {
            releases = self
                .get_admin_json("/template-releases", "template releases")
                .await?;
            live_pools = self.get_admin_json("/warm-pools", "warm pools").await?;
            for p in &live_pools {
                planned_pool_meta
                    .entry(p.id)
                    .or_insert_with(|| (p.updated_at.clone(), p.managed_by));
            }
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
            warn_policy_only_untagged_pools(
                state,
                camp_scope,
                &scope,
                &releases,
                &live_pools,
                &mut rescan_warnings,
            );
            report.warm_pools = fresh_warm_pools;
            for w in rescan_warnings {
                report.push_warning(w);
            }
            for item in fresh_disabled
                .into_iter()
                .filter(|i| matches!(i.outcome, Planned | Conflict))
            {
                match report
                    .disabled_warm_pools
                    .iter_mut()
                    .find(|e| e.id == item.id)
                {
                    Some(e) => {
                        e.outcome = item.outcome;
                        e.template_name = e.template_name.clone().or(item.template_name);
                    }
                    None => report.disabled_warm_pools.push(item),
                }
            }
            record_inferred_candidates(
                store,
                state_lock,
                state,
                report.target_environment,
                &report.disabled_warm_pools,
            )?;
            reconcile_unchanged_temp_tags(
                &mut report.temporary_template_tags,
                &releases,
                &mut report.warnings,
            );
            self.delete_planned_temp_tags(
                &mut report.temporary_template_tags,
                |rel_id| scope.release_ids.contains(&rel_id),
                &mut report.warnings,
            )
            .await?;
        }
        let mut retired_ids = BTreeSet::new();
        let mut conflicted_fence_shapes = BTreeSet::new();
        let mut refreshed_pools_pre_fence = false;
        let check_settled_conflicts = !state.rollback_conflicted_pool_ids.is_empty()
            && report.disabled_warm_pools.iter().any(|e| {
                e.outcome == Unchanged && state.rollback_conflicted_pool_ids.contains(&e.id)
            });
        if pools_supported
            && (report
                .disabled_warm_pools
                .iter()
                .any(|e| e.outcome == Planned)
                || check_settled_conflicts)
        {
            let fresh_pools: Vec<WarmPoolConfigResponse> =
                self.get_admin_json("/warm-pools", "warm pools").await?;
            let fresh_by_id: std::collections::BTreeMap<Uuid, &WarmPoolConfigResponse> =
                fresh_pools.iter().map(|p| (p.id, p)).collect();
            for entry in &mut report.disabled_warm_pools {
                if entry.outcome != Planned {
                    continue;
                }
                match (planned_pool_meta.get(&entry.id), fresh_by_id.get(&entry.id)) {
                    (_, None) => {
                        entry.outcome = Unchanged;
                        clear_inferred_candidate(store, state_lock, state, entry.id)?;
                        continue;
                    }
                    (_, Some(fresh)) if !fresh.enabled && fresh.target_ready_slots == 0 => {
                        entry.outcome = Unchanged;
                        clear_inferred_candidate(store, state_lock, state, entry.id)?;
                        continue;
                    }
                    (Some((prev_updated, prev_owner)), Some(fresh))
                        if fresh.updated_at != *prev_updated || fresh.managed_by != *prev_owner =>
                    {
                        entry.outcome = Conflict;
                        record_conflicted_candidate(store, state_lock, state, entry.id)?;
                        conflicted_fence_shapes.insert((
                            fresh.template_release_id,
                            fresh.vcpu,
                            fresh.memory_mib,
                        ));
                        report.warnings.push(format!(
                            "warm-pool config {} changed concurrently before retirement (updated_at {} -> {}); skipping retirement",
                            entry.id, prev_updated, fresh.updated_at
                        ));
                        continue;
                    }
                    _ => {}
                }
                let url = warm_pool_retire_url(&self.base_url, entry.id);
                entry.outcome = match self
                    .send_write(self.http.post(url), None, WARM_POOL_CHECK)
                    .await
                {
                    Ok(_) => {
                        retired_ids.insert(entry.id);
                        clear_inferred_candidate(store, state_lock, state, entry.id)?;
                        Applied
                    }
                    Err(CliError::Api { status: 404, .. }) => {
                        clear_inferred_candidate(store, state_lock, state, entry.id)?;
                        Unchanged
                    }
                    Err(CliError::Api { status: 405, .. }) => {
                        return Err(unsupported_retire_error("HTTP 405"));
                    }
                    Err(other) => return Err(other),
                };
            }
            for entry in &mut report.disabled_warm_pools {
                if entry.outcome == Unchanged
                    && state.rollback_conflicted_pool_ids.contains(&entry.id)
                    && fresh_by_id
                        .get(&entry.id)
                        .is_some_and(|p| p.enabled || p.target_ready_slots > 0)
                {
                    entry.outcome = Conflict;
                    let msg = format!(
                        "warm-pool config {} was re-enabled concurrently; preserving conflict and skipping fence",
                        entry.id
                    );
                    if !report.warnings.contains(&msg) {
                        report.warnings.push(msg);
                    }
                }
            }
            live_pools = fresh_pools;
            refreshed_pools_pre_fence = true;
        }
        clear_retired_inferred_candidates(store, state_lock, state, &report.disabled_warm_pools)?;
        // Fence standalone candidates with 0-slot manual configs before blocking `--target`.
        if pools_supported {
            if !refreshed_pools_pre_fence
                && !build_fences(
                    &scope,
                    &releases,
                    &live_pools,
                    &retired_ids,
                    &effective_policies,
                    &live_policies,
                )
                .is_empty()
            {
                live_pools = self.get_admin_json("/warm-pools", "warm pools").await?;
            }
            for p in &live_pools {
                if scope.release_ids.contains(&p.template_release_id)
                    && !retired_ids.contains(&p.id)
                    && planned_pool_meta
                        .get(&p.id)
                        .is_none_or(|(u, m)| *u != p.updated_at || *m != p.managed_by)
                    && !report
                        .disabled_warm_pools
                        .iter()
                        .any(|e| e.id == p.id && e.outcome == Conflict)
                {
                    record_conflicted_candidate(store, state_lock, state, p.id)?;
                    conflicted_fence_shapes.insert((p.template_release_id, p.vcpu, p.memory_mib));
                    report.disabled_warm_pools.push(DisabledWarmPoolEntry {
                        id: p.id,
                        template_name: p.template_name.parse().ok(),
                        outcome: Conflict,
                    });
                    let msg = format!(
                        "warm-pool config {} changed concurrently during rollback; skipping fence",
                        p.id
                    );
                    if !report.warnings.contains(&msg) {
                        report.warnings.push(msg);
                    }
                }
            }
            for e in &report.disabled_warm_pools {
                if e.outcome == Conflict
                    && let Some(p) = live_pools.iter().find(|p| p.id == e.id)
                {
                    conflicted_fence_shapes.insert((p.template_release_id, p.vcpu, p.memory_mib));
                }
            }
            report.candidate_pool_fences = build_fences(
                &scope,
                &releases,
                &live_pools,
                &retired_ids,
                &effective_policies,
                &live_policies,
            );
            report.candidate_pool_fences.retain(|f| {
                !conflicted_fence_shapes.contains(&(f.template_release_id, f.vcpu, f.memory_mib))
            });
            let pools_url = warm_pools_url(&self.base_url);
            for e in &mut report.candidate_pool_fences {
                if let Some(body) = e.upsert.take() {
                    self.send_write(self.http.put(&pools_url).json(&body), None, WARM_POOL_CHECK)
                        .await?;
                    e.outcome = Applied;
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
            .await
            .map_err(|err| attach_warnings(err, &report.warnings))?;
            let outcome = if policy_steps.is_empty() {
                Unchanged
            } else {
                Applied
            };
            report.policy = Some(PolicyRollbackReport {
                baseline_generation: plan.baseline_generation,
                initial_live_generation: plan.initial_live_generation,
                final_generation: generation,
                restored_default_environment_ref: plan.restored_default,
                outcome,
                steps: policy_steps,
            });
        }
        if pools_supported {
            if need_pool_rescan {
                verify_no_twin_reenable_hazard(
                    state,
                    TwinReenablePolicy {
                        target_environment: report.target_environment,
                        live_policy: live_policy.as_ref(),
                        policy_plan,
                    },
                    &scope,
                    &releases,
                    &report.warm_pools,
                )?;
            }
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
                    Ok(actual_rel) => {
                        touch.release_id = actual_rel;
                        touch.outcome = Applied;
                    }
                    Err(CliError::Api { status: 412, .. }) => {
                        touch.outcome = Conflict;
                        failed_digests.insert(touch.digest_key.clone());
                    }
                    Err(other) => return Err(other),
                }
            }
            let ranked_touches: Vec<_> = report
                .retention_tag_touches
                .iter()
                .map(|t| (t.digest_key.clone(), t.release_id, t.tag.clone()))
                .collect();
            let mut recovered = std::collections::BTreeMap::new();
            for (key, rel_id, tag) in report.preserve_guards_after_touch_conflict(
                &scope.release_ids,
                &releases,
                &failed_digests,
            ) {
                match self.promote_template_tag(rel_id, &tag, Some(rel_id)).await {
                    Ok(actual_rel) => {
                        recovered.insert(key.clone(), (actual_rel, tag.clone()));
                        report
                            .retention_tag_touches
                            .iter_mut()
                            .filter(|t| t.digest_key == key && t.outcome == Conflict)
                            .for_each(|t| t.outcome = Unchanged);
                        report.retention_tag_touches.push(RetentionTagTouchEntry {
                            template_name: key.0.clone(),
                            tag,
                            release_id: actual_rel,
                            outcome: Applied,
                            digest_key: key,
                        });
                    }
                    Err(CliError::Api { status: 412, .. }) => {}
                    Err(other) => return Err(other),
                }
            }
            // Re-touch higher-ranked incumbents so a recovered lower-ranked guard touch
            // cannot hold the newest `modified_at` when a smaller `retain_releases` writes.
            if let Some(first_rec) = ranked_touches
                .iter()
                .position(|(k, _, _)| recovered.contains_key(k))
            {
                for (key, rel_id, tag) in ranked_touches.iter().skip(first_rec + 1) {
                    let (replay_rel, replay_tag) =
                        if let Some((rec_rel, rec_tag)) = recovered.get(key) {
                            (*rec_rel, rec_tag)
                        } else if failed_digests.contains(key) {
                            continue;
                        } else {
                            (*rel_id, tag)
                        };
                    match self
                        .promote_template_tag(replay_rel, replay_tag, Some(replay_rel))
                        .await
                    {
                        Ok(_) => {}
                        Err(CliError::Api { status: 412, .. }) => {
                            failed_digests.insert(key.clone());
                            recovered.remove(key);
                            report
                                .retention_tag_touches
                                .iter_mut()
                                .filter(|t| &t.digest_key == key && t.outcome == Applied)
                                .for_each(|t| t.outcome = Conflict);
                        }
                        Err(other) => return Err(other),
                    }
                }
            }
            if failed_digests.iter().any(|k| !recovered.contains_key(k)) {
                protected.retain(|k| !failed_digests.contains(k) || recovered.contains_key(k));
                report.block_unprotected_retention_policies(
                    &scope.non_twin_release_ids,
                    &scope.release_ids,
                    &releases,
                    &protected,
                );
                let unrecovered_templates: BTreeSet<_> = failed_digests
                    .iter()
                    .filter(|k| !recovered.contains_key(*k))
                    .map(|(tpl, _)| tpl)
                    .collect();
                for entry in &mut report.warm_pool_policies {
                    if entry.saved.enabled
                        && entry.upsert.is_some()
                        && unrecovered_templates.contains(&entry.saved.template_name)
                    {
                        entry.upsert = None;
                        entry.outcome = RollbackOutcome::Blocked;
                        let msg = format!(
                            "warm-pool policy {} ({}vcpu/{}MiB) retention restore (retain_releases={}) is blocked because a concurrent tag move (412) invalidated the release snapshot; re-run rollback after tags settle",
                            entry.saved.template_name,
                            entry.saved.vcpu,
                            entry.saved.memory_mib,
                            entry.saved.retain_releases,
                        );
                        if !report.warnings.contains(&msg) {
                            report.warnings.push(msg);
                        }
                    }
                }
            }
        }
        self.apply_warm_pool_policies(&mut report.warm_pool_policies, false)
            .await?;
        if report
            .temporary_template_tags
            .iter()
            .any(|e| e.outcome == Unchanged && e.previous_release_id.is_none())
        {
            releases = self
                .get_admin_json("/template-releases", "template releases")
                .await?;
            reconcile_unchanged_temp_tags(
                &mut report.temporary_template_tags,
                &releases,
                &mut report.warnings,
            );
        }
        self.delete_planned_temp_tags(
            &mut report.temporary_template_tags,
            |_| true,
            &mut report.warnings,
        )
        .await?;
        // Original upserts propagate onto active twins; refresh when multiple saved pools share a template.
        let upserted = self
            .sync_saved_warm_pools(&mut report.warm_pools, &mut report.warnings)
            .await?;
        let multi: BTreeSet<_> = upserted
            .into_iter()
            .filter(|t| {
                report
                    .warm_pools
                    .iter()
                    .filter(|e| &e.saved.template_name == t)
                    .count()
                    > 1
            })
            .collect();
        if !multi.is_empty() {
            self.refresh_saved_warm_pools(&mut report.warm_pools, &multi, &mut report.warnings)
                .await?;
            verify_no_twin_reenable_hazard(
                state,
                TwinReenablePolicy {
                    target_environment: report.target_environment,
                    live_policy: live_policy.as_ref(),
                    policy_plan,
                },
                &scope,
                &releases,
                &report.warm_pools,
            )?;
            let synced = self
                .sync_saved_warm_pools(&mut report.warm_pools, &mut report.warnings)
                .await?;
            if !synced.is_empty() {
                self.refresh_saved_warm_pools(&mut report.warm_pools, &multi, &mut report.warnings)
                    .await?;
                for e in &mut report.warm_pools {
                    if e.upsert.take().is_some() {
                        e.outcome = Conflict;
                        let msg = format!(
                            "saved warm pool {} ({}) drifted after final multi-pool sync; re-run rollback or reconcile manually",
                            e.saved.template_name, e.saved.template_release_id
                        );
                        if !report.warnings.contains(&msg) {
                            report.warnings.push(msg);
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

fn attach_warnings(err: CliError, warnings: &[String]) -> CliError {
    if warnings.is_empty() {
        return err;
    }
    let suffix = format!("\nrollback warnings:\n- {}", warnings.join("\n- "));
    match err {
        CliError::Api { status, body } => CliError::Api {
            status,
            body: format!("{body}{suffix}"),
        },
        other => CliError::Argument(format!("{other}{suffix}")),
    }
}

#[cfg(test)]
mod plan_tests;
#[cfg(test)]
mod pools_tests;
#[cfg(test)]
mod regression_tests;
#[cfg(test)]
mod tests;
