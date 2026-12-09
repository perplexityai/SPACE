//! Pure validation and planning for `runtime upgrade rollback`.

use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};

use jiff::Timestamp;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_template_model::{TemplateBuildJobState, TemplateName, TemplateTag};
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use super::report::{
    CampaignRollbackEntry, CandidateFenceEntry, PolicyRollbackReport, PolicyStepReport,
    RollbackOutcome, TagRollbackEntry, WarmPoolPolicyRollbackEntry, WireCampaign,
};
use crate::{
    admin_client::{CliError, WarmPoolConfigOwner, WarmPoolConfigResponse},
    cli::RuntimeCampaignKindArg,
    runtime::upgrade::{
        Paged, PolicyEnvironmentState, SavedPolicySnapshot, UpgradePolicy, UpgradeState,
        describe_legacy,
        records::{SavedTemplateTag, SavedWarmPoolConfig, SavedWarmPoolPolicy, WireWarmPoolPolicy},
    },
};

const REASON_MAX_CHARS: usize = 1024;

pub(super) fn pool_shape(p: &SavedWarmPoolConfig) -> (Uuid, u32, u32, bool) {
    (p.template_release_id, p.vcpu, p.memory_mib, p.encryptable)
}

pub(super) fn live_pool_shape(p: &WarmPoolConfigResponse) -> (Uuid, u32, u32, bool) {
    (p.template_release_id, p.vcpu, p.memory_mib, p.encryptable)
}

#[derive(Debug, Deserialize)]
pub(super) struct WireCampaignPage {
    pub(super) campaigns: Vec<WireCampaign>,
    pub(super) next_after: Option<Uuid>,
}

impl Paged for WireCampaignPage {
    fn next_after(&self) -> Option<Uuid> {
        self.next_after
    }
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct WireTemplateRelease {
    pub(super) id: Uuid,
    pub(super) template_name: TemplateName,
    #[serde(default)]
    pub(super) runtime: String,
    pub(super) content_hash: String,
    pub(super) tags: Vec<String>,
    #[serde(default)]
    pub(super) created_at: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum PolicyOperation {
    State(EnvironmentReference, PolicyEnvironmentState, bool),
    Memory(EnvironmentReference, bool, bool),
    Default(EnvironmentReference, bool),
}

impl PolicyOperation {
    pub(super) fn to_report_step(
        &self,
        outcome: RollbackOutcome,
        resulting_generation: u64,
    ) -> PolicyStepReport {
        let sfx = |s: bool| if s { " (strand)" } else { "" };
        let (kind, environment_ref, detail) = match *self {
            Self::State(env, state, strand) => {
                ("set_state", env, format!("state -> {state}{}", sfx(strand)))
            }
            Self::Memory(env, retire, strand) => (
                "set_memory",
                env,
                format!(
                    "memory -> {}{}",
                    if retire { "retire" } else { "unretire" },
                    sfx(strand)
                ),
            ),
            Self::Default(env, strand) => (
                "set_default",
                env,
                format!("default -> {env}{}", sfx(strand)),
            ),
        };
        PolicyStepReport {
            kind,
            environment_ref,
            detail,
            outcome,
            resulting_generation,
        }
    }
}

pub(super) struct PolicyPlan {
    pub(super) baseline_generation: u64,
    pub(super) initial_live_generation: u64,
    pub(super) restored_default: Option<EnvironmentReference>,
    pub(super) restored_states: BTreeMap<EnvironmentReference, PolicyEnvironmentState>,
    pub(super) pre_tag_ops: Vec<PolicyOperation>,
    pub(super) post_pool_disable_ops: Vec<PolicyOperation>,
}

impl PolicyPlan {
    pub(super) fn blocking_envs(&self) -> BTreeSet<EnvironmentReference> {
        self.pre_tag_ops
            .iter()
            .chain(&self.post_pool_disable_ops)
            .filter_map(|op| match *op {
                PolicyOperation::State(env, PolicyEnvironmentState::Blocked, _) => Some(env),
                _ => None,
            })
            .collect()
    }

    pub(super) fn retiring_memory_envs(&self) -> BTreeSet<EnvironmentReference> {
        self.pre_tag_ops
            .iter()
            .chain(&self.post_pool_disable_ops)
            .filter_map(|op| match *op {
                PolicyOperation::Memory(env, true, _) => Some(env),
                _ => None,
            })
            .collect()
    }

    pub(super) fn dry_run_report(&self) -> PolicyRollbackReport {
        let mut generation = self.initial_live_generation;
        let mut steps = Vec::new();
        for op in self.pre_tag_ops.iter().chain(&self.post_pool_disable_ops) {
            generation += 1;
            steps.push(op.to_report_step(RollbackOutcome::Planned, generation));
        }
        PolicyRollbackReport {
            baseline_generation: self.baseline_generation,
            initial_live_generation: self.initial_live_generation,
            final_generation: generation,
            restored_default_environment_ref: self.restored_default,
            outcome: planned_or_unchanged(!steps.is_empty()),
            steps,
        }
    }
}

pub(super) fn validate_reason(reason: &str) -> Result<(), CliError> {
    let chars = reason.chars().count();
    if chars == 0 || reason.trim().is_empty() || chars > REASON_MAX_CHARS || reason.contains('\0') {
        return Err(CliError::Argument(format!(
            "--reason must be 1 to {REASON_MAX_CHARS} characters (not all whitespace) with no NUL"
        )));
    }
    Ok(())
}

pub(super) fn validate_state_tags(state: &UpgradeState) -> Result<(), CliError> {
    let mut saved_keys = BTreeSet::new();
    for item in &state.saved_template_tags {
        let key = (item.template_name.clone(), item.tag.clone());
        if !saved_keys.insert(key.clone()) {
            return Err(CliError::Argument(format!(
                "duplicate saved template tag {}:{} in rollback state file",
                key.0, key.1
            )));
        }
    }

    let mut temp_keys = BTreeSet::new();
    for item in &state.temporary_template_tags {
        if item.tag == TemplateTag::latest() {
            return Err(CliError::Argument(format!(
                "temporary_template_tags cannot delete {}:{}; record the prior release in saved_template_tags instead",
                item.template_name, item.tag
            )));
        }
        let key = (item.template_name.clone(), item.tag.clone());
        if saved_keys.contains(&key) {
            return Err(CliError::Argument(format!(
                "template tag {}:{} appears in both saved and temporary tag lists",
                key.0, key.1
            )));
        }
        if !temp_keys.insert(key.clone()) {
            return Err(CliError::Argument(format!(
                "duplicate temporary template tag {}:{} in rollback state file",
                key.0, key.1
            )));
        }
    }
    Ok(())
}

fn validate_baseline_snapshot(baseline: &SavedPolicySnapshot) -> Result<(), CliError> {
    let mut seen = BTreeSet::new();
    for env in &baseline.environments {
        if !seen.insert(env.environment_ref) {
            return Err(CliError::Argument(format!(
                "duplicate environment {} in saved baseline_policy",
                env.environment_ref
            )));
        }
        if baseline.default_environment_ref.is_none()
            && env.state == PolicyEnvironmentState::Blocked
        {
            return Err(CliError::Argument(format!(
                "saved baseline_policy marks {} as blocked without a default_environment_ref",
                env.environment_ref
            )));
        }
        if env.state == PolicyEnvironmentState::Allowed && env.memory_retired {
            return Err(CliError::Argument(format!(
                "saved baseline_policy marks {} as allowed with memory_retired=true",
                env.environment_ref
            )));
        }
        if baseline.default_environment_ref.is_none() && env.memory_retired {
            return Err(CliError::Argument(format!(
                "saved baseline_policy marks {} as memory_retired=true without a default_environment_ref",
                env.environment_ref
            )));
        }
    }
    if let Some(def) = baseline.default_environment_ref
        && let Some(entry) = baseline
            .environments
            .iter()
            .find(|e| e.environment_ref == def)
    {
        if entry.state != PolicyEnvironmentState::Allowed {
            return Err(CliError::Argument(format!(
                "saved baseline_policy default_environment_ref {def} must have state allowed (got {})",
                entry.state
            )));
        }
        if entry.memory_retired {
            return Err(CliError::Argument(format!(
                "saved baseline_policy default_environment_ref {def} cannot have memory_retired=true"
            )));
        }
    }
    Ok(())
}

const fn planned_or_unchanged(changed: bool) -> RollbackOutcome {
    if changed {
        RollbackOutcome::Planned
    } else {
        RollbackOutcome::Unchanged
    }
}

pub(super) fn strip_sha256(hash: &str) -> &str {
    hash.strip_prefix("sha256:").unwrap_or(hash)
}

pub(super) fn plan_campaigns(campaigns: Vec<WireCampaign>) -> Vec<CampaignRollbackEntry> {
    campaigns
        .into_iter()
        .map(|campaign| CampaignRollbackEntry {
            outcome: planned_or_unchanged(!campaign.phase.is_finished()),
            campaign,
            draining_items: None,
        })
        .collect()
}

pub(super) fn plan_policy_restore(
    baseline: &SavedPolicySnapshot,
    live: &UpgradePolicy,
    target_environment: Option<EnvironmentReference>,
    default_override: Option<EnvironmentReference>,
    strand: bool,
    warnings: &mut Vec<String>,
) -> Result<PolicyPlan, CliError> {
    validate_baseline_snapshot(baseline)?;

    if live.legacy_unbound_allowed != baseline.legacy_unbound_allowed {
        warnings.push(format!(
            "legacy_unbound_allowed is {} on the cluster vs {} in the saved baseline; the Admin API exposes no write endpoint to change it",
            describe_legacy(live.legacy_unbound_allowed),
            describe_legacy(baseline.legacy_unbound_allowed),
        ));
    }

    let desired_default = match (baseline.default_environment_ref, live.default_environment_ref) {
        (Some(saved_def), _) => {
            if let Some(req_def) = default_override {
                return Err(CliError::Argument(format!(
                    "--default {req_def} is not allowed when saved baseline_policy already records default_environment_ref {saved_def}"
                )));
            }
            Some(saved_def)
        }
        (None, None) => {
            if let Some(req_def) = default_override {
                return Err(CliError::Argument(format!(
                    "--default {req_def} is not allowed when neither baseline nor live policy sets default_environment_ref"
                )));
            }
            None
        }
        (None, Some(live_def)) => Some(default_override.ok_or_else(|| {
            CliError::Argument(format!(
                "baseline policy had no default_environment_ref, and the Admin API can't clear default_environment_ref once set (currently {live_def}); pass --default <ENVIRONMENT> to choose the rollback default"
            ))
        })?),
    };
    if target_environment.is_none()
        && let Some(live_def) = live.default_environment_ref
        && Some(live_def) != desired_default
        && !baseline
            .environments
            .iter()
            .any(|e| e.environment_ref == live_def)
    {
        warnings.push(format!(
            "previous live default {live_def} is not listed in baseline_policy and no target_environment was recorded; pass --target {live_def} to block it"
        ));
    }

    let mut sim_map: BTreeMap<_, _> = live
        .environments
        .iter()
        .map(|e| (e.environment_ref, (e.state, e.memory_retired)))
        .collect();
    let mut sim_default = live.default_environment_ref;

    let mut desired: BTreeMap<_, _> = baseline
        .environments
        .iter()
        .map(|e| (e.environment_ref, (e.state, e.memory_retired)))
        .collect();
    if let Some(def) = desired_default {
        desired.insert(def, (PolicyEnvironmentState::Allowed, false));
    }
    for (&env, &(_, live_mem)) in &sim_map {
        if let Entry::Vacant(vacant) = desired.entry(env)
            && desired_default.is_some()
            && target_environment == Some(env)
        {
            // Only block the explicit rollback target so concurrent rollouts
            // and unrecorded non-target environments aren't altered.
            vacant.insert((PolicyEnvironmentState::Blocked, live_mem));
        }
    }

    let mut pre_tag_ops = Vec::new();
    for (&env, &(_, want_mem)) in &desired {
        if let Some(&(cur_state, true)) = sim_map.get(&env)
            && !want_mem
        {
            if cur_state != PolicyEnvironmentState::Deprecated {
                pre_tag_ops.push(PolicyOperation::State(
                    env,
                    PolicyEnvironmentState::Deprecated,
                    false,
                ));
            }
            pre_tag_ops.push(PolicyOperation::Memory(env, false, false));
            sim_map.insert(env, (PolicyEnvironmentState::Deprecated, false));
        }
    }

    if let Some(def) = desired_default
        && sim_map.get(&def).map(|(s, _)| *s) == Some(PolicyEnvironmentState::Blocked)
    {
        pre_tag_ops.push(PolicyOperation::State(
            def,
            PolicyEnvironmentState::Allowed,
            false,
        ));
        sim_map.insert(def, (PolicyEnvironmentState::Allowed, false));
    }
    for (&env, &(want_state, _)) in &desired {
        if Some(env) == sim_default
            || (Some(env) == desired_default && sim_default != desired_default)
        {
            continue;
        }
        if want_state.executes() && sim_map.get(&env).map(|(s, _)| *s) != Some(want_state) {
            let cur_mem = sim_map.get(&env).is_some_and(|(_, m)| *m);
            pre_tag_ops.push(PolicyOperation::State(env, want_state, false));
            sim_map.insert(env, (want_state, cur_mem));
        }
    }

    if let Some(def) = desired_default
        && sim_default != Some(def)
    {
        pre_tag_ops.push(PolicyOperation::Default(def, strand));
        let def_mem = sim_map.get(&def).is_some_and(|(_, m)| *m);
        sim_default = Some(def);
        sim_map.insert(def, (PolicyEnvironmentState::Allowed, def_mem));
    }

    let mut post_pool_disable_ops = Vec::new();
    for (&env, &(want_state, want_mem)) in &desired {
        let (mut cur_state, cur_mem) = sim_map
            .get(&env)
            .copied()
            .map_or((None, false), |(s, m)| (Some(s), m));
        if want_mem && !cur_mem {
            if cur_state != Some(PolicyEnvironmentState::Deprecated) {
                post_pool_disable_ops.push(PolicyOperation::State(
                    env,
                    PolicyEnvironmentState::Deprecated,
                    false,
                ));
                cur_state = Some(PolicyEnvironmentState::Deprecated);
            }
            post_pool_disable_ops.push(PolicyOperation::Memory(env, true, strand));
        }
        if cur_state != Some(want_state) {
            post_pool_disable_ops.push(PolicyOperation::State(
                env,
                want_state,
                want_state == PolicyEnvironmentState::Blocked && strand,
            ));
        }
        sim_map.insert(env, (want_state, want_mem));
    }

    Ok(PolicyPlan {
        baseline_generation: baseline.generation,
        initial_live_generation: live.generation,
        restored_default: sim_default,
        restored_states: sim_map.into_iter().map(|(e, (s, _))| (e, s)).collect(),
        pre_tag_ops,
        post_pool_disable_ops,
    })
}

pub(super) fn plan_template_tags(
    saved_tags: &[SavedTemplateTag],
    temp_tags: &[SavedTemplateTag],
    releases: &[WireTemplateRelease],
    warnings: &mut Vec<String>,
) -> Result<(Vec<TagRollbackEntry>, Vec<TagRollbackEntry>), CliError> {
    let by_id: BTreeMap<Uuid, &WireTemplateRelease> = releases.iter().map(|r| (r.id, r)).collect();

    let find_holder = |item: &SavedTemplateTag| {
        releases.iter().find(|r| {
            r.template_name == item.template_name && r.tags.iter().any(|t| t == item.tag.as_str())
        })
    };

    let mut tag_entries = Vec::with_capacity(saved_tags.len());
    for saved in saved_tags {
        let Some(target_rel) = by_id.get(&saved.release_id) else {
            return Err(CliError::Argument(format!(
                "saved template tag {}:{} references missing release {}",
                saved.template_name, saved.tag, saved.release_id
            )));
        };
        if target_rel.template_name != saved.template_name {
            return Err(CliError::Argument(format!(
                "saved template tag {}:{} references release {} owned by {}",
                saved.template_name, saved.tag, saved.release_id, target_rel.template_name
            )));
        }
        let holder = find_holder(saved);
        let on_digest = holder.is_some_and(|h| {
            h.id == saved.release_id
                || strip_sha256(&h.content_hash) == strip_sha256(&target_rel.content_hash)
        });
        let mut resolved = saved.clone();
        if on_digest && let Some(h) = holder {
            resolved.release_id = h.id;
        }
        let outcome = planned_or_unchanged(!on_digest);
        tag_entries.push(TagRollbackEntry {
            saved: resolved,
            previous_release_id: holder.map(|h| h.id),
            outcome,
        });
    }

    let temp_entries = temp_tags
        .iter()
        .map(|temp| {
            let holder = find_holder(temp);
            let recorded_rel = by_id.get(&temp.release_id).copied();
            let mut resolved = temp.clone();
            let outcome = match holder {
                None => RollbackOutcome::Unchanged,
                Some(h)
                    if h.id == temp.release_id
                        || recorded_rel.is_some_and(|rec| {
                            strip_sha256(&h.content_hash) == strip_sha256(&rec.content_hash)
                        }) =>
                {
                    resolved.release_id = h.id;
                    RollbackOutcome::Planned
                }
                Some(h) => {
                    warnings.push(format!(
                        "temporary tag {}:{} moved from recorded release {} to unrelated release {}; leaving tag in place",
                        temp.template_name, temp.tag, temp.release_id, h.id
                    ));
                    RollbackOutcome::Conflict
                }
            };
            TagRollbackEntry {
                saved: resolved,
                previous_release_id: holder.map(|h| h.id),
                outcome,
            }
        })
        .collect();

    Ok((tag_entries, temp_entries))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct CampaignScope {
    pub(super) allow_unrecorded_twin_digest: bool,
    pub(super) allow_candidate_fences: bool,
    pub(super) earliest_target_campaign_ts: Option<Timestamp>,
}

impl Default for CampaignScope {
    fn default() -> Self {
        Self {
            allow_unrecorded_twin_digest: false,
            allow_candidate_fences: true,
            earliest_target_campaign_ts: None,
        }
    }
}

pub(super) fn classify_template_campaign_scope(
    target_environment: Option<EnvironmentReference>,
    all_campaigns: &[WireCampaign],
    live_policy: Option<&UpgradePolicy>,
    policy_plan: Option<&PolicyPlan>,
) -> CampaignScope {
    let Some(target) = target_environment else {
        return CampaignScope::default();
    };
    let is_blocked = |env: EnvironmentReference| match policy_plan {
        Some(plan) => plan.restored_states.get(&env) == Some(&PolicyEnvironmentState::Blocked),
        None => live_policy.is_some_and(|p| {
            p.environments
                .iter()
                .any(|e| e.environment_ref == env && e.state == PolicyEnvironmentState::Blocked)
        }),
    };
    let mut has_target_templates = false;
    let mut other_twin_risk = false;
    let mut outgoing_twin_risk = false;
    let mut unparseable_target_ts = false;
    let mut earliest_target_campaign_ts: Option<Timestamp> = None;
    for camp in all_campaigns {
        if camp.kind != RuntimeCampaignKindArg::Templates.as_str() {
            continue;
        }
        if camp.to_environment_ref == target {
            has_target_templates = true;
            if let Ok(ts) = camp.created_at.parse::<Timestamp>() {
                earliest_target_campaign_ts =
                    Some(earliest_target_campaign_ts.map_or(ts, |cur| cur.min(ts)));
            } else {
                unparseable_target_ts = true;
            }
        } else if !is_blocked(camp.to_environment_ref) {
            other_twin_risk = true;
            if camp.from_environment_ref == target {
                outgoing_twin_risk = true;
            }
        }
    }
    CampaignScope {
        allow_unrecorded_twin_digest: has_target_templates
            && !other_twin_risk
            && !unparseable_target_ts,
        allow_candidate_fences: !outgoing_twin_risk,
        earliest_target_campaign_ts,
    }
}

#[derive(Default)]
pub(super) struct CandidatePoolScope {
    pub(super) release_ids: BTreeSet<Uuid>,
    pub(super) non_twin_release_ids: BTreeSet<Uuid>,
    pub(super) standalone_release_ids: BTreeSet<Uuid>,
    pub(super) allow_candidate_fences: bool,
}

impl CandidatePoolScope {
    pub(super) fn from_releases(
        state: &UpgradeState,
        target_environment: Option<EnvironmentReference>,
        camp_scope: CampaignScope,
        live_pools: &[WarmPoolConfigResponse],
        releases: &[WireTemplateRelease],
    ) -> Self {
        let by_id: BTreeMap<Uuid, &WireTemplateRelease> =
            releases.iter().map(|r| (r.id, r)).collect();
        let mut earliest_by_hash: BTreeMap<(&str, &str), (Timestamp, Uuid)> = BTreeMap::new();
        let mut unparseable_hashes: BTreeSet<(&str, &str)> = BTreeSet::new();
        for r in releases {
            let key = (r.template_name.as_str(), strip_sha256(&r.content_hash));
            let Ok(ts) = r.created_at.parse::<Timestamp>() else {
                unparseable_hashes.insert(key);
                continue;
            };
            earliest_by_hash
                .entry(key)
                .and_modify(|cur| *cur = (*cur).min((ts, r.id)))
                .or_insert((ts, r.id));
        }
        let inferred_twin_ids: BTreeSet<Uuid> = releases
            .iter()
            .filter(|r| {
                let key = (r.template_name.as_str(), strip_sha256(&r.content_hash));
                r.tags.is_empty()
                    && !unparseable_hashes.contains(&key)
                    && earliest_by_hash
                        .get(&key)
                        .is_some_and(|(_, orig_id)| *orig_id != r.id)
            })
            .map(|r| r.id)
            .collect();

        let known_envs = state.known_release_environments();
        let recorded_cand_pools: BTreeSet<Uuid> =
            state.recorded_candidate_pool_ids().into_iter().collect();
        let saved_shapes: BTreeSet<(Uuid, u32, u32, bool)> = state
            .saved_warm_pools
            .iter()
            .chain(&state.saved_autoscaler_warm_pools)
            .map(pool_shape)
            .chain(
                state
                    .fenced_pool_shapes
                    .iter()
                    .map(|f| (f.template_release_id, f.vcpu, f.memory_mib, false)),
            )
            .collect();
        let non_target_env = |id: Uuid| {
            known_envs
                .get(&id)
                .is_some_and(|env| target_environment.is_some_and(|t| *env != t))
        };
        let pool_backed_releases: BTreeSet<Uuid> = live_pools
            .iter()
            .filter(|p| {
                recorded_cand_pools.contains(&p.id) && !saved_shapes.contains(&live_pool_shape(p))
            })
            .map(|p| p.template_release_id)
            .filter(|&id| !non_target_env(id))
            .collect();

        let target_build_releases: BTreeSet<Uuid> = state
            .pending_builds
            .iter()
            .filter(|j| {
                Some(j.environment) == target_environment
                    && !matches!(
                        j.terminal_state,
                        Some(
                            TemplateBuildJobState::Unspecified
                                | TemplateBuildJobState::Failed
                                | TemplateBuildJobState::PublishFailed
                        )
                    )
            })
            .filter_map(|j| {
                let priors = j.prior_release_ids.as_ref()?;
                let raw = j.content_hash.as_ref()?.to_string();
                let bare = strip_sha256(&raw);
                let (in_priors, created): (Vec<_>, Vec<_>) = releases
                    .iter()
                    .filter(|r| {
                        (r.runtime.is_empty() || r.runtime == "fc")
                            && r.template_name.as_str() == j.template_name.as_str()
                            && strip_sha256(&r.content_hash) == bare
                    })
                    .partition(|r| priors.contains(&r.id));
                match (in_priors.is_empty(), created.as_slice()) {
                    (true, [sole]) if !non_target_env(sole.id) => Some(sole.id),
                    _ => None,
                }
            })
            .collect();

        let verified_candidates = state.verified_candidate_release_ids();
        let explicit_candidates: BTreeSet<Uuid> = verified_candidates
            .iter()
            .copied()
            .filter(|&id| !non_target_env(id))
            .chain(pool_backed_releases.iter().copied())
            .chain(target_build_releases.iter().copied())
            .chain(
                known_envs
                    .iter()
                    .filter(|(_, env)| Some(**env) == target_environment)
                    .map(|(&id, _)| id),
            )
            .collect();

        let excluded_release_ids: BTreeSet<Uuid> = state
            .saved_template_tags
            .iter()
            .map(|t| t.release_id)
            .chain(state.saved_warm_pools.iter().map(|p| p.template_release_id))
            .chain(
                state
                    .saved_autoscaler_warm_pools
                    .iter()
                    .map(|p| p.template_release_id)
                    .filter(|id| !explicit_candidates.contains(id)),
            )
            .chain(
                state
                    .fenced_pool_shapes
                    .iter()
                    .map(|f| f.template_release_id)
                    .filter(|id| !explicit_candidates.contains(id)),
            )
            .chain(
                known_envs
                    .iter()
                    .filter(|(_, env)| target_environment.is_some_and(|t| **env != t))
                    .map(|(&id, _)| id),
            )
            .collect();
        let excluded_digests: BTreeSet<(&TemplateName, &str)> = excluded_release_ids
            .iter()
            .filter_map(|id| by_id.get(id))
            .map(|r| (&r.template_name, strip_sha256(&r.content_hash)))
            .collect();
        // A zero-slot `PUT /warm-pools` on a candidate also writes disabled configs to sibling
        // releases sharing the same `(template_name, content_hash)` (`upsert_manual_config`), so
        // withhold manual fencing whenever any out-of-scope release shares that digest.
        let out_of_scope_digests: BTreeSet<(&TemplateName, &str)> = releases
            .iter()
            .filter(|r| !explicit_candidates.contains(&r.id))
            .map(|r| (&r.template_name, strip_sha256(&r.content_hash)))
            .collect();
        let is_safe_standalone = |id: Uuid| {
            !excluded_release_ids.contains(&id)
                && !inferred_twin_ids.contains(&id)
                && !by_id.get(&id).is_some_and(|r| {
                    let key = (&r.template_name, strip_sha256(&r.content_hash));
                    excluded_digests.contains(&key) || out_of_scope_digests.contains(&key)
                })
        };

        let drill_ids: BTreeSet<Uuid> = state.drill_release_ids.iter().copied().collect();
        let non_twin_release_ids: BTreeSet<Uuid> = explicit_candidates
            .iter()
            .copied()
            .filter(|&id| is_safe_standalone(id))
            .collect();
        let standalone_release_ids: BTreeSet<Uuid> = non_twin_release_ids
            .iter()
            .copied()
            .filter(|id| !drill_ids.contains(id))
            .collect();
        let twin_set: BTreeSet<Uuid> = explicit_candidates
            .into_iter()
            .filter(|id| !non_twin_release_ids.contains(id))
            .collect();

        let mut unrecorded_twins = Vec::new();
        if camp_scope.allow_unrecorded_twin_digest {
            for &id in &inferred_twin_ids {
                let admitted = by_id.get(&id).is_some_and(|r| {
                    excluded_digests.contains(&(&r.template_name, strip_sha256(&r.content_hash)))
                        && camp_scope
                            .earliest_target_campaign_ts
                            .is_none_or(|camp_ts| {
                                r.created_at
                                    .parse::<Timestamp>()
                                    .ok()
                                    .is_some_and(|rel_ts| rel_ts >= camp_ts)
                            })
                });
                if admitted {
                    unrecorded_twins.push(id);
                }
            }
        }
        let release_ids: BTreeSet<Uuid> = non_twin_release_ids
            .iter()
            .copied()
            .chain(
                twin_set
                    .into_iter()
                    .chain(unrecorded_twins)
                    .filter(|id| !excluded_release_ids.contains(id)),
            )
            .collect();
        Self {
            release_ids,
            non_twin_release_ids,
            standalone_release_ids,
            allow_candidate_fences: camp_scope.allow_candidate_fences,
        }
    }
}

fn build_candidate_fence_body(
    release_id: Uuid,
    template_name: &TemplateName,
    vcpu: u32,
    memory_mib: u32,
    disk_mib: Option<u32>,
) -> Value {
    json!({
        "template_release_id": release_id,
        "template_name": template_name.as_str(),
        "vcpu": vcpu,
        "memory_mib": memory_mib,
        "disk_mib": disk_mib,
        "reset_disk_to_template_default": false,
        "target_ready_slots": 0,
        "refill_per_tick": 1,
        "max_warming_slots": 1,
        "enabled": false,
        "encryptable": false,
    })
}

pub(super) fn plan_candidate_pool_fences<'a>(
    allow_fences: bool,
    standalone_releases: impl IntoIterator<Item = (Uuid, &'a TemplateName)>,
    live_pools: &[WarmPoolConfigResponse],
    retired_or_planned_ids: &BTreeSet<Uuid>,
    effective_policies: &[SavedWarmPoolPolicy],
    live_policies: &[WireWarmPoolPolicy],
) -> Vec<CandidateFenceEntry> {
    if !allow_fences {
        return Vec::new();
    }
    let saved_by_key: BTreeMap<(&TemplateName, u32, u32), &SavedWarmPoolPolicy> =
        effective_policies
            .iter()
            .map(|p| ((&p.template_name, p.vcpu, p.memory_mib), p))
            .collect();
    let mut out = Vec::new();
    for (rel_id, tpl_name) in standalone_releases {
        let mut shapes: BTreeMap<(u32, u32), Option<u32>> = BTreeMap::new();
        for p in effective_policies
            .iter()
            .filter(|p| p.enabled && &p.template_name == tpl_name)
        {
            shapes.insert((p.vcpu, p.memory_mib), p.disk_mib);
        }
        for lp in live_policies
            .iter()
            .filter(|lp| lp.runtime == "fc" && lp.enabled && &lp.template_name == tpl_name)
        {
            let key = (&lp.template_name, lp.vcpu, lp.memory_mib);
            if !saved_by_key.get(&key).is_some_and(|s| !s.enabled) {
                shapes
                    .entry((lp.vcpu, lp.memory_mib))
                    .or_insert(lp.disk_mib);
            }
        }
        for ((vcpu, memory_mib), disk_mib) in shapes {
            let already_fenced = live_pools.iter().any(|p| {
                !p.encryptable
                    && p.managed_by == WarmPoolConfigOwner::Manual
                    && (p.template_release_id, p.vcpu, p.memory_mib) == (rel_id, vcpu, memory_mib)
                    && ((!p.enabled && p.target_ready_slots == 0)
                        || retired_or_planned_ids.contains(&p.id))
            });
            let outcome = planned_or_unchanged(!already_fenced);
            let upsert = (!already_fenced)
                .then(|| build_candidate_fence_body(rel_id, tpl_name, vcpu, memory_mib, disk_mib));
            out.push(CandidateFenceEntry {
                template_release_id: rel_id,
                template_name: tpl_name.clone(),
                vcpu,
                memory_mib,
                disk_mib,
                outcome,
                upsert,
            });
        }
    }
    out
}

pub(super) fn find_matching_live_pool<'a>(
    saved: &SavedWarmPoolConfig,
    live_pools: &'a [WarmPoolConfigResponse],
) -> Option<&'a WarmPoolConfigResponse> {
    let shape = pool_shape(saved);
    live_pools
        .iter()
        .find(|p| !saved.id.is_nil() && p.id == saved.id)
        .or_else(|| live_pools.iter().find(|p| live_pool_shape(p) == shape))
}

pub(super) fn matches_saved_warm_pool(
    saved: &SavedWarmPoolConfig,
    require_manual: bool,
    live_pools: &[WarmPoolConfigResponse],
) -> bool {
    find_matching_live_pool(saved, live_pools)
        .is_some_and(|live| saved.matches_live(live, require_manual))
}

pub(super) fn plan_warm_pool_policies(
    saved_policies: &[SavedWarmPoolPolicy],
    live_policies: &[WireWarmPoolPolicy],
) -> Vec<WarmPoolPolicyRollbackEntry> {
    saved_policies
        .iter()
        .map(|saved| {
            let live = live_policies.iter().find(|p| {
                p.runtime == "fc"
                    && (&p.template_name, p.vcpu, p.memory_mib)
                        == (&saved.template_name, saved.vcpu, saved.memory_mib)
            });
            let matches = live.is_some_and(|l| {
                l.clone()
                    .into_saved()
                    .ok()
                    .is_some_and(|live_saved| saved.matches_live(&live_saved))
            });
            WarmPoolPolicyRollbackEntry {
                saved: saved.clone(),
                outcome: planned_or_unchanged(!matches),
                upsert: (!matches).then(|| saved.to_upsert_body()),
                defer_until_fenced: saved.enabled,
            }
        })
        .collect()
}

const TWIN_ORIGINAL_MARKER: &str = "tag its original release ";

pub(super) fn extract_twin_original_id(body: &str) -> Option<Uuid> {
    let parsed = serde_json::from_str::<Value>(body).ok();
    let text = parsed
        .as_ref()
        .and_then(|v| v.get("message").or_else(|| v.get("error")))
        .and_then(Value::as_str)
        .unwrap_or(body);
    let token = text
        .split_once(TWIN_ORIGINAL_MARKER)?
        .1
        .split(|c: char| !c.is_ascii_hexdigit() && c != '-')
        .next()?;
    Uuid::parse_str(token).ok()
}
