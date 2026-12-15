//! HTTP execution primitives and pure rollback helpers for `runtime upgrade rollback`.

use std::collections::{BTreeMap, BTreeSet};

use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_template_model::TemplateTag;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::json;
use uuid::Uuid;

use super::{
    ROLLBACK_CHECK,
    plan::{
        CampaignScope, CandidatePoolScope, PolicyOperation, PolicyPlan, WireCampaignPage,
        WireTemplateRelease, extract_twin_original_id, plan_candidate_pool_fences, strip_sha256,
    },
    report::{
        CandidateFenceEntry, PolicyStepReport,
        RollbackOutcome::{Applied, Conflict, Planned, Unchanged},
        TagRollbackEntry, WireCampaign,
    },
};
use crate::{
    admin_client::{ADMIN_API_PREFIX, AdminClient, CliError, WarmPoolConfigResponse},
    cli::RuntimeCampaignKindArg,
    runtime::{
        POLICY_CHECK, runtime_environments_url,
        upgrade::{
            PolicyEnvironmentState, UpgradePolicy, UpgradeState, decode,
            records::{SavedWarmPoolPolicy, WireWarmPoolPolicy},
        },
        with_query,
    },
};

#[derive(Deserialize)]
struct AbortCampaignResponse {
    #[serde(default)]
    draining: u64,
}

#[derive(Deserialize)]
struct PolicyGenerationResponse {
    generation: u64,
}

impl AdminClient {
    pub(super) async fn get_admin_json<T: DeserializeOwned>(
        &self,
        suffix: &str,
        what: &str,
    ) -> Result<T, CliError> {
        let url = format!("{}{ADMIN_API_PREFIX}{suffix}", self.base_url);
        decode(&self.send(self.http.get(url)).await?, what)
    }
    pub(super) async fn fetch_optional<T: DeserializeOwned>(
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
    pub(super) async fn fetch_campaigns(&self) -> Result<Vec<WireCampaign>, CliError> {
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
    pub(super) async fn resolve_rollback_campaigns(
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
        for &id in state_campaign_ids
            .iter()
            .chain(explicit_ids)
            .filter(|&&id| seen.insert(id))
        {
            let camp = match by_id.get(&id) {
                Some(&live) => live.clone(),
                None => {
                    self.get_admin_json(&format!("/runtime-upgrade-campaigns/{id}"), "campaign")
                        .await?
                }
            };
            resolved.push(camp);
        }
        for live in all_campaigns.iter().filter(|c| !c.phase.is_finished()) {
            let touches_target = effective_target
                .is_some_and(|t| live.to_environment_ref == t || live.from_environment_ref == t);
            let blocks_policy = (live.kind == RuntimeCampaignKindArg::Templates.as_str()
                && blocking_envs.contains(&live.from_environment_ref))
                || (live.kind == RuntimeCampaignKindArg::SandboxMemoryDrops.as_str()
                    && retiring_mem_envs.contains(&live.from_environment_ref));
            if (touches_target || blocks_policy) && seen.insert(live.id) {
                resolved.push(live.clone());
            }
        }
        Ok(resolved)
    }
    pub(super) async fn apply_policy_ops(
        &self,
        ops: &[PolicyOperation],
        reason: &str,
        generation: &mut u64,
        steps: &mut Vec<PolicyStepReport>,
    ) -> Result<(), CliError> {
        for op in ops {
            *generation = self.apply_policy_operation(op, reason, *generation).await?;
            steps.push(op.to_report_step(Applied, *generation));
        }
        Ok(())
    }
    pub(super) async fn abort_campaign_idempotent(
        &self,
        id: Uuid,
        reason: &str,
    ) -> Result<Option<u64>, CliError> {
        let url = format!(
            "{}{ADMIN_API_PREFIX}/runtime-upgrade-campaigns/{id}:abort",
            self.base_url
        );
        let req = self.http.post(url).json(&json!({ "reason": reason }));
        match self.send_write(req, None, "runtime campaign list").await {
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
    pub(super) async fn apply_policy_operation(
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
    pub(super) async fn promote_template_tag(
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
    pub(super) async fn delete_planned_temp_tags(
        &self,
        entries: &mut [TagRollbackEntry],
        allow: impl Fn(Uuid) -> bool,
        warnings: &mut Vec<String>,
    ) -> Result<(), CliError> {
        let mut deleted_indices = Vec::new();
        for (idx, e) in entries.iter_mut().enumerate() {
            if e.outcome != Planned || !allow(e.saved.release_id) {
                continue;
            }
            let url = format!(
                "{}{ADMIN_API_PREFIX}/template-releases/{}/tags/{}",
                self.base_url,
                e.saved.release_id,
                e.saved.tag.as_str()
            );
            match self
                .send_write(self.http.delete(url), None, ROLLBACK_CHECK)
                .await
            {
                Ok(_) => deleted_indices.push(idx),
                Err(CliError::Api { status: 404, .. }) => e.outcome = Unchanged,
                Err(other) => return Err(other),
            }
        }
        if deleted_indices.is_empty() {
            return Ok(());
        }
        // Release-scoped DELETE returns 204 even when 0 rows matched (for example,
        // if the tag moved concurrently to another release); verify the tag is gone.
        let releases: Vec<WireTemplateRelease> = self
            .get_admin_json("/template-releases", "template releases")
            .await?;
        for idx in deleted_indices {
            let Some(e) = entries.get_mut(idx) else {
                continue;
            };
            if let Some(holder) = releases.iter().find(|r| {
                r.template_name == e.saved.template_name
                    && r.tags.iter().any(|t| t == e.saved.tag.as_str())
            }) {
                e.previous_release_id = Some(holder.id);
                e.outcome = Conflict;
                let msg = format!(
                    "temporary tag {}:{} moved from recorded release {} to release {} during deletion; leaving tag in place",
                    e.saved.template_name, e.saved.tag, e.saved.release_id, holder.id
                );
                if !warnings.contains(&msg) {
                    warnings.push(msg);
                }
            } else {
                e.outcome = Applied;
            }
        }
        Ok(())
    }
}

pub(super) fn reject_blocked_env_reopen(
    live_policy: Option<&UpgradePolicy>,
    policy_plan: Option<&PolicyPlan>,
) -> Result<(), CliError> {
    let (Some(live), Some(plan)) = (live_policy, policy_plan) else {
        return Ok(());
    };
    for env in &live.environments {
        if env.state != PolicyEnvironmentState::Blocked
            || plan.restored_states.get(&env.environment_ref)
                != Some(&PolicyEnvironmentState::Blocked)
        {
            continue;
        }
        let reopens = plan
            .pre_tag_ops
            .iter()
            .chain(&plan.post_pool_disable_ops)
            .any(|op| {
                matches!(
                    op,
                    PolicyOperation::State(e, PolicyEnvironmentState::Deprecated, _)
                        if *e == env.environment_ref
                )
            });
        if reopens {
            return Err(CliError::Argument(format!(
                "rollback refuses to temporarily transition blocked environment {} to deprecated to change memory_retired while both live and baseline policies keep it blocked",
                env.environment_ref
            )));
        }
    }
    Ok(())
}

pub(super) fn build_fences(
    sc: &CandidatePoolScope,
    rels: &[WireTemplateRelease],
    pools: &[WarmPoolConfigResponse],
    ids: &BTreeSet<Uuid>,
    eff: &[SavedWarmPoolPolicy],
    live: &[WireWarmPoolPolicy],
) -> Vec<CandidateFenceEntry> {
    let standalone = rels
        .iter()
        .filter(|r| sc.standalone_release_ids.contains(&r.id))
        .map(|r| (r.id, &r.template_name));
    plan_candidate_pool_fences(sc.allow_candidate_fences, standalone, pools, ids, eff, live)
}

pub(super) fn warn_policy_only_untagged_pools(
    state: &UpgradeState,
    camp_scope: CampaignScope,
    scope: &CandidatePoolScope,
    releases: &[WireTemplateRelease],
    pools: &[WarmPoolConfigResponse],
    warnings: &mut Vec<String>,
) {
    let policy_only = camp_scope.allow_unrecorded_twin_digest
        && state.saved_template_tags.is_empty()
        && !state.has_recorded_releases();
    for p in pools.iter().filter(|p| {
        policy_only
            && p.enabled
            && !scope.release_ids.contains(&p.template_release_id)
            && releases
                .iter()
                .any(|r| r.id == p.template_release_id && r.tags.is_empty())
    }) {
        warnings.push(format!(
            "enabled untagged pool {} on release {} could not be attributed to target from a policy-only capture; verify and retire manually if it is a candidate twin",
            p.id, p.template_release_id
        ));
    }
}

pub(super) fn reconcile_unchanged_temp_tags(
    entries: &mut [TagRollbackEntry],
    releases: &[WireTemplateRelease],
    warnings: &mut Vec<String>,
) {
    let by_id: std::collections::BTreeMap<Uuid, &WireTemplateRelease> =
        releases.iter().map(|r| (r.id, r)).collect();
    for entry in entries
        .iter_mut()
        .filter(|e| e.outcome == Unchanged && e.previous_release_id.is_none())
    {
        let Some(holder) = releases.iter().find(|r| {
            r.template_name == entry.saved.template_name
                && r.tags.iter().any(|t| t == entry.saved.tag.as_str())
        }) else {
            continue;
        };
        let same_build = holder.id == entry.saved.release_id
            || by_id.get(&entry.saved.release_id).is_some_and(|rec| {
                strip_sha256(&holder.content_hash) == strip_sha256(&rec.content_hash)
            });
        entry.previous_release_id = Some(holder.id);
        if same_build {
            entry.saved.release_id = holder.id;
            entry.outcome = Planned;
        } else {
            entry.outcome = Conflict;
            let msg = format!(
                "temporary tag {}:{} moved from recorded release {} to unrelated release {}; leaving tag in place",
                entry.saved.template_name, entry.saved.tag, entry.saved.release_id, holder.id
            );
            if !warnings.contains(&msg) {
                warnings.push(msg);
            }
        }
    }
}
