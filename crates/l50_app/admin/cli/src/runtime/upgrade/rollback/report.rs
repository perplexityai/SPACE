//! Wire campaign models, structured rollback report types, and text formatting.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    time::Duration,
};

use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_template_model::{TemplateBuildJobState, TemplateName, TemplateTag};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use super::WARM_POOL_CHECK;
use crate::{
    admin_client::{
        ADMIN_API_PREFIX, AdminClient, CliError, WarmPoolConfigOwner, WarmPoolConfigResponse,
        warm_pool_retire_url,
    },
    runtime::upgrade::{
        UpgradeState, opt_env,
        records::{FencedPoolShape, SavedTemplateTag, SavedWarmPoolConfig, SavedWarmPoolPolicy},
    },
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum RollbackOutcome {
    Planned,
    Applied,
    Unchanged,
    Blocked,
    Conflict,
    Unverified,
}

impl RollbackOutcome {
    pub(super) const fn is_incomplete(self) -> bool {
        matches!(self, Self::Blocked | Self::Conflict | Self::Unverified)
    }
}

impl fmt::Display for RollbackOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Planned => "planned",
            Self::Applied => "applied",
            Self::Unchanged => "unchanged",
            Self::Blocked => "blocked",
            Self::Conflict => "conflict",
            Self::Unverified => "unverified",
        })
    }
}

impl SavedWarmPoolConfig {
    pub(super) fn from_fenced(fenced: &FencedPoolShape, policy: &SavedWarmPoolPolicy) -> Self {
        Self {
            id: Uuid::nil(),
            template_release_id: fenced.template_release_id,
            template_name: fenced.template_name.clone(),
            content_hash: String::new(),
            vcpu: fenced.vcpu,
            memory_mib: fenced.memory_mib,
            disk_mib: fenced.disk_mib.or(policy.disk_mib),
            target_ready_slots: policy.min_ready_slots,
            refill_per_tick: policy.refill_per_tick,
            max_warming_slots: policy.max_warming_slots,
            namespace: fenced
                .namespace
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            enabled: true,
            encryptable: false,
        }
    }

    /// Omit `content_hash` when `template_release_id` is pinned so `named_release`
    /// matches `(id, template_name)` regardless of bare vs `sha256:` hash spelling,
    /// and omit `namespace` because Kubernetes warm-pool upserts bind the cluster's
    /// configured namespace.
    pub(super) fn to_rollback_upsert_body(&self) -> Value {
        json!({
            "template_name": self.template_name.as_str(),
            "template_release_id": self.template_release_id,
            "vcpu": self.vcpu,
            "memory_mib": self.memory_mib,
            "disk_mib": self.disk_mib,
            "reset_disk_to_template_default": self.disk_mib.is_none(),
            "target_ready_slots": self.target_ready_slots,
            "refill_per_tick": self.refill_per_tick,
            "max_warming_slots": self.max_warming_slots,
            "enabled": self.enabled,
            "encryptable": self.encryptable,
        })
    }

    pub(super) fn saved_namespace(&self) -> Option<&str> {
        self.namespace.as_deref().filter(|ns| !ns.is_empty())
    }

    pub(super) fn namespace_matches(&self, live_namespace: &str) -> bool {
        self.saved_namespace().is_none_or(|ns| ns == live_namespace)
    }

    pub(super) fn matches_live(&self, live: &WarmPoolConfigResponse, require_manual: bool) -> bool {
        self.namespace_matches(&live.namespace)
            && (!require_manual || live.managed_by == WarmPoolConfigOwner::Manual)
            && live.template_release_id == self.template_release_id
            && live.template_name == self.template_name.as_str()
            && (live.vcpu, live.memory_mib, live.disk_mib)
                == (self.vcpu, self.memory_mib, self.disk_mib)
            && (
                live.target_ready_slots,
                live.refill_per_tick,
                live.max_warming_slots,
            ) == (
                self.target_ready_slots,
                self.refill_per_tick,
                self.max_warming_slots,
            )
            && (live.enabled, live.encryptable) == (self.enabled, self.encryptable)
    }
}

impl SavedWarmPoolPolicy {
    pub(super) fn matches_live(&self, live: &Self) -> bool {
        (
            &self.template_name,
            self.vcpu,
            self.memory_mib,
            self.disk_mib,
        ) == (
            &live.template_name,
            live.vcpu,
            live.memory_mib,
            live.disk_mib,
        ) && (
            self.min_ready_slots,
            self.max_ready_slots,
            self.refill_per_tick,
            self.max_warming_slots,
            self.retain_releases,
            self.enabled,
            self.disk_io,
        ) == (
            live.min_ready_slots,
            live.max_ready_slots,
            live.refill_per_tick,
            live.max_warming_slots,
            live.retain_releases,
            live.enabled,
            live.disk_io,
        )
    }
}

impl UpgradeState {
    pub(in crate::runtime::upgrade) fn known_release_environments(
        &self,
    ) -> BTreeMap<Uuid, EnvironmentReference> {
        self.release_environments.clone()
    }

    pub(in crate::runtime::upgrade) fn verified_candidate_release_ids(&self) -> Vec<Uuid> {
        self.rebuilt_release_ids
            .iter()
            .chain(&self.drill_release_ids)
            .copied()
            .collect()
    }

    pub(in crate::runtime::upgrade) fn has_recorded_releases(&self) -> bool {
        !self.rebuilt_release_ids.is_empty()
            || !self.drill_release_ids.is_empty()
            || !self.release_environments.is_empty()
            || self.pending_builds.iter().any(|j| {
                j.content_hash.is_some()
                    && j.prior_release_ids.is_some()
                    && !matches!(
                        j.terminal_state,
                        Some(
                            TemplateBuildJobState::Unspecified
                                | TemplateBuildJobState::Failed
                                | TemplateBuildJobState::PublishFailed
                        )
                    )
            })
    }

    pub(in crate::runtime::upgrade) fn has_warm_pool_work(&self) -> bool {
        !self.saved_warm_pools.is_empty()
            || !self.saved_autoscaler_warm_pools.is_empty()
            || !self.fenced_pool_shapes.is_empty()
            || !self.saved_warm_pool_policies.is_empty()
            || !self.clamped_warm_pool_policies.is_empty()
    }

    pub(in crate::runtime::upgrade) fn has_pool_state(&self) -> bool {
        !self.saved_warm_pools.is_empty()
            || !self.saved_autoscaler_warm_pools.is_empty()
            || !self.fenced_pool_shapes.is_empty()
            || !self.created_warm_pool_ids.is_empty()
            || !self.rollback_inferred_pool_ids.is_empty()
            || !self.rollback_conflicted_pool_ids.is_empty()
    }

    pub(in crate::runtime::upgrade) fn collect_state_warnings(&self, warnings: &mut Vec<String>) {
        let in_flight = self
            .pending_builds
            .iter()
            .filter(|j| j.terminal_state.is_none())
            .count();
        if in_flight > 0 {
            warnings.push(format!(
                "{in_flight} in-flight template build job(s) remain recorded in state file; wait for them to finish or cancel them so late builds don't register candidate releases after rollback"
            ));
        }
    }

    pub(in crate::runtime::upgrade) fn summary_lines(&self) -> Vec<String> {
        let mut lines = Vec::new();
        if !self.campaign_ids.is_empty() {
            lines.push(format!("Campaigns recorded: {}", self.campaign_ids.len()));
        }
        let saved_pools = self.saved_warm_pools.len() + self.saved_autoscaler_warm_pools.len();
        let cand_pools = self.created_warm_pool_ids.len()
            + self.rollback_inferred_pool_ids.len()
            + self.rollback_conflicted_pool_ids.len();
        if saved_pools > 0 || cand_pools > 0 || !self.fenced_pool_shapes.is_empty() {
            lines.push(format!(
                "Warm pools: {saved_pools} saved baseline, {cand_pools} candidate, {} fenced shape(s)",
                self.fenced_pool_shapes.len()
            ));
        }
        let pols = self.effective_warm_pool_policies().len();
        if pols > 0 {
            lines.push(format!("Warm-pool policies saved: {pols}"));
        }
        let saved_tags = self.saved_template_tags.len();
        let temp_tags = self.temporary_template_tags.len();
        if saved_tags > 0 || temp_tags > 0 {
            lines.push(format!(
                "Template tags: {saved_tags} saved, {temp_tags} temporary/guard"
            ));
        }
        if !self.pending_builds.is_empty() {
            lines.push(format!(
                "Build jobs recorded: {}",
                self.pending_builds.len()
            ));
        }
        lines
    }

    pub(in crate::runtime::upgrade) fn effective_warm_pool_policies(
        &self,
    ) -> Vec<SavedWarmPoolPolicy> {
        let mut out = self.saved_warm_pool_policies.clone();
        let mut seen: BTreeSet<(TemplateName, u32, u32)> = out
            .iter()
            .map(|p| (p.template_name.clone(), p.vcpu, p.memory_mib))
            .collect();
        for policy in &self.clamped_warm_pool_policies {
            if seen.insert((policy.template_name.clone(), policy.vcpu, policy.memory_mib)) {
                out.push(policy.clone());
            }
        }
        out
    }

    pub(in crate::runtime::upgrade) fn recorded_candidate_pool_ids(&self) -> Vec<Uuid> {
        self.created_warm_pool_ids
            .iter()
            .chain(&self.rollback_inferred_pool_ids)
            .chain(&self.rollback_conflicted_pool_ids)
            .copied()
            .collect()
    }

    pub(in crate::runtime::upgrade) fn restorable_warm_pools(
        &self,
        candidate_releases: &BTreeSet<Uuid>,
        effective_policies: &[SavedWarmPoolPolicy],
        warnings: &mut Vec<String>,
    ) -> Vec<(SavedWarmPoolConfig, bool)> {
        let mut seen_shapes = BTreeSet::new();
        let mut out: Vec<(SavedWarmPoolConfig, bool)> = Vec::new();
        for manual in &self.saved_warm_pools {
            seen_shapes.insert((
                manual.template_release_id,
                manual.vcpu,
                manual.memory_mib,
                manual.encryptable,
            ));
            out.push((manual.clone(), true));
        }

        for fenced in &self.fenced_pool_shapes {
            let key = (
                fenced.template_release_id,
                fenced.vcpu,
                fenced.memory_mib,
                false,
            );
            if !seen_shapes.insert(key) {
                continue;
            }
            if candidate_releases.contains(&fenced.template_release_id) {
                continue;
            }
            if let Some(auto_pool) = self.saved_autoscaler_warm_pools.iter().find(|p| {
                !p.encryptable
                    && (p.template_release_id, p.vcpu, p.memory_mib)
                        == (fenced.template_release_id, fenced.vcpu, fenced.memory_mib)
            }) {
                if auto_pool.enabled {
                    warnings.push(format!(
                        "restoring fenced autoscaler shape {} ({} vCPU / {} MiB) on release {} via warm-pool upsert restores slots under manual ownership because the Admin API exposes no endpoint to return ownership to autoscaler",
                        fenced.template_name, fenced.vcpu, fenced.memory_mib, fenced.template_release_id
                    ));
                    out.push((auto_pool.clone(), false));
                }
                continue;
            }
            if let Some(policy) = effective_policies.iter().find(|p| {
                p.enabled
                    && p.template_name == fenced.template_name
                    && (p.vcpu, p.memory_mib) == (fenced.vcpu, fenced.memory_mib)
            }) {
                if policy.min_ready_slots > 0 {
                    warnings.push(format!(
                        "restoring fenced autoscaler shape {} ({} vCPU / {} MiB) on release {} via warm-pool upsert restores slots under manual ownership because the Admin API exposes no endpoint to return ownership to autoscaler",
                        fenced.template_name, fenced.vcpu, fenced.memory_mib, fenced.template_release_id
                    ));
                    out.push((SavedWarmPoolConfig::from_fenced(fenced, policy), false));
                } else if policy.max_ready_slots > 0 {
                    warnings.push(format!(
                        "fenced scale-from-zero shape {} ({} vCPU / {} MiB) on release {} remains manually fenced at 0 slots",
                        fenced.template_name, fenced.vcpu, fenced.memory_mib, fenced.template_release_id
                    ));
                }
            }
        }
        out
    }

    pub(in crate::runtime::upgrade) fn record_inferred_candidates(
        &mut self,
        planned_pool_ids: impl IntoIterator<Item = Uuid>,
    ) -> bool {
        let existing: BTreeSet<Uuid> = self.recorded_candidate_pool_ids().into_iter().collect();
        let mut changed = false;
        for id in planned_pool_ids {
            if !existing.contains(&id) && !self.rollback_inferred_pool_ids.contains(&id) {
                self.rollback_inferred_pool_ids.push(id);
                changed = true;
            }
        }
        changed
    }
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct CandidateFenceEntry {
    pub(super) template_release_id: Uuid,
    pub(super) template_name: TemplateName,
    pub(super) vcpu: u32,
    pub(super) memory_mib: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) disk_mib: Option<u32>,
    pub(super) outcome: RollbackOutcome,
    #[serde(skip)]
    pub(super) upsert: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(super) struct RetentionTagTouchEntry {
    pub(super) template_name: TemplateName,
    pub(super) tag: TemplateTag,
    pub(super) release_id: Uuid,
    pub(super) outcome: RollbackOutcome,
    #[serde(skip)]
    pub(super) digest_key: (TemplateName, String),
}

impl RollbackReport {
    pub(super) fn push_warning(&mut self, msg: String) {
        if !self.warnings.contains(&msg) {
            self.warnings.push(msg);
        }
    }

    #[cfg(test)]
    pub(super) fn stub(
        target_environment: Option<EnvironmentReference>,
        temporary_template_tags: Vec<TagRollbackEntry>,
        fenced_release_id: Uuid,
    ) -> Self {
        Self {
            dry_run: false,
            complete: true,
            cluster_id: Uuid::nil(),
            cluster_name: "a".into(),
            state_file: "s".into(),
            target_environment,
            campaigns: vec![],
            policy: None,
            template_tags: vec![],
            temporary_template_tags,
            retention_tag_touches: vec![],
            disabled_warm_pools: vec![],
            candidate_pool_fences: vec![CandidateFenceEntry {
                template_release_id: fenced_release_id,
                template_name: "seed".parse().unwrap(),
                vcpu: 2,
                memory_mib: 2048,
                disk_mib: None,
                outcome: RollbackOutcome::Applied,
                upsert: Some(json!({})),
            }],
            warm_pools: vec![],
            warm_pool_policies: vec![],
            warnings: vec![],
        }
    }

    pub(super) fn has_active_work(&self) -> bool {
        let active = |o: RollbackOutcome| o != RollbackOutcome::Unchanged;
        self.campaigns.iter().any(|e| active(e.outcome))
            || self.policy.as_ref().is_some_and(|p| active(p.outcome))
            || self.template_tags.iter().any(|e| active(e.outcome))
            || self
                .temporary_template_tags
                .iter()
                .any(|e| active(e.outcome))
            || self.retention_tag_touches.iter().any(|e| active(e.outcome))
            || self.disabled_warm_pools.iter().any(|e| active(e.outcome))
            || self.candidate_pool_fences.iter().any(|e| active(e.outcome))
            || self.warm_pool_policies.iter().any(|e| active(e.outcome))
            || self.warm_pools.iter().any(|e| active(e.outcome))
    }

    pub(super) fn refresh_completeness(&mut self) -> bool {
        let inc = |o: RollbackOutcome| o.is_incomplete();
        let any_incomplete = self.campaigns.iter().any(|e| inc(e.outcome))
            || self.policy.as_ref().is_some_and(|p| inc(p.outcome))
            || self.template_tags.iter().any(|e| inc(e.outcome))
            || self.temporary_template_tags.iter().any(|e| inc(e.outcome))
            || self.retention_tag_touches.iter().any(|e| inc(e.outcome))
            || self.disabled_warm_pools.iter().any(|e| inc(e.outcome))
            || self.candidate_pool_fences.iter().any(|e| inc(e.outcome))
            || self.warm_pools.iter().any(|e| inc(e.outcome))
            || self.warm_pool_policies.iter().any(|e| inc(e.outcome));
        self.complete = !any_incomplete;
        self.complete
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(in crate::runtime::upgrade) enum CampaignPhase {
    Canary,
    Rolling,
    Paused,
    Completed,
    Aborted,
}

impl CampaignPhase {
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::Canary => "canary",
            Self::Rolling => "rolling",
            Self::Paused => "paused",
            Self::Completed => "completed",
            Self::Aborted => "aborted",
        }
    }

    pub(super) const fn is_finished(self) -> bool {
        matches!(self, Self::Completed | Self::Aborted)
    }
}

impl fmt::Display for CampaignPhase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(in crate::runtime::upgrade) struct WireCampaign {
    pub(super) id: Uuid,
    pub(super) kind: String,
    pub(super) from_environment_ref: EnvironmentReference,
    pub(super) to_environment_ref: EnvironmentReference,
    #[serde(rename(serialize = "previous_phase", deserialize = "phase"))]
    pub(super) phase: CampaignPhase,
    #[serde(default, skip_serializing)]
    pub(super) created_at: String,
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct CampaignRollbackEntry {
    #[serde(flatten)]
    pub(super) campaign: WireCampaign,
    pub(super) outcome: RollbackOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) draining_items: Option<u64>,
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct PolicyStepReport {
    pub(super) kind: &'static str,
    pub(super) environment_ref: EnvironmentReference,
    pub(super) detail: String,
    pub(super) outcome: RollbackOutcome,
    pub(super) resulting_generation: u64,
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct PolicyRollbackReport {
    pub(super) baseline_generation: u64,
    pub(super) initial_live_generation: u64,
    pub(super) final_generation: u64,
    pub(super) restored_default_environment_ref: Option<EnvironmentReference>,
    pub(super) outcome: RollbackOutcome,
    pub(super) steps: Vec<PolicyStepReport>,
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct TagRollbackEntry {
    #[serde(flatten)]
    pub(super) saved: SavedTemplateTag,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) previous_release_id: Option<Uuid>,
    pub(super) outcome: RollbackOutcome,
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct DisabledWarmPoolEntry {
    pub(super) id: Uuid,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) template_name: Option<TemplateName>,
    pub(super) outcome: RollbackOutcome,
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct WarmPoolRollbackEntry {
    #[serde(flatten)]
    pub(super) saved: SavedWarmPoolConfig,
    pub(super) outcome: RollbackOutcome,
    #[serde(skip)]
    pub(super) require_manual: bool,
    #[serde(skip)]
    pub(super) upsert: Option<Value>,
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct WarmPoolPolicyRollbackEntry {
    #[serde(flatten)]
    pub(super) saved: SavedWarmPoolPolicy,
    pub(super) outcome: RollbackOutcome,
    #[serde(skip)]
    pub(super) upsert: Option<Value>,
    #[serde(skip)]
    pub(super) defer_until_fenced: bool,
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct RollbackReport {
    pub(super) dry_run: bool,
    pub(super) complete: bool,
    pub(super) cluster_id: Uuid,
    pub(super) cluster_name: String,
    pub(super) state_file: String,
    pub(super) target_environment: Option<EnvironmentReference>,
    pub(super) campaigns: Vec<CampaignRollbackEntry>,
    pub(super) policy: Option<PolicyRollbackReport>,
    pub(super) template_tags: Vec<TagRollbackEntry>,
    pub(super) temporary_template_tags: Vec<TagRollbackEntry>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(super) retention_tag_touches: Vec<RetentionTagTouchEntry>,
    pub(super) disabled_warm_pools: Vec<DisabledWarmPoolEntry>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(super) candidate_pool_fences: Vec<CandidateFenceEntry>,
    pub(super) warm_pools: Vec<WarmPoolRollbackEntry>,
    pub(super) warm_pool_policies: Vec<WarmPoolPolicyRollbackEntry>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(super) warnings: Vec<String>,
}

pub(super) fn render_rollback_report(r: &RollbackReport) -> String {
    use fmt::Write as _;
    let header = match (r.dry_run, r.complete) {
        (true, true) => "Runtime upgrade rollback (dry run)",
        (true, false) => "Runtime upgrade rollback (dry run, INCOMPLETE)",
        (false, true) => "Runtime upgrade rollback: COMPLETED",
        (false, false) => "Runtime upgrade rollback: INCOMPLETE",
    };
    let env_str = opt_env(r.target_environment);
    let mut out = format!(
        "{header}\nCluster: {} ({})\nState file: {}\nTarget environment: {env_str}\n",
        r.cluster_name, r.cluster_id, r.state_file,
    );
    if r.campaigns.is_empty() {
        out.push_str("Campaigns: none active");
    } else {
        out.push_str("Campaigns:");
        for c in &r.campaigns {
            let (id, kind, phase, outc) =
                (c.campaign.id, &c.campaign.kind, c.campaign.phase, c.outcome);
            let drain = c
                .draining_items
                .map_or_else(String::new, |n| format!(", {n} draining"));
            let _ = write!(out, "\n- {id} ({kind}, was {phase}): {outc}{drain}");
        }
    }
    match &r.policy {
        None => out.push_str("\nPolicy: no baseline saved in state file"),
        Some(p) => {
            let def = opt_env(p.restored_default_environment_ref);
            let _ = write!(
                out,
                "\nPolicy: {} (baseline gen {}, live gen {} -> {}, default {def})",
                p.outcome, p.baseline_generation, p.initial_live_generation, p.final_generation,
            );
            for s in &p.steps {
                let _ = write!(
                    out,
                    "\n- {} ({}): {}",
                    s.environment_ref, s.outcome, s.detail
                );
            }
        }
    }
    if !r.template_tags.is_empty()
        || !r.temporary_template_tags.is_empty()
        || !r.retention_tag_touches.is_empty()
    {
        out.push_str("\nTemplate tags:");
        for t in &r.template_tags {
            let s = &t.saved;
            let _ = write!(
                out,
                "\n- {}:{} -> {} ({})",
                s.template_name, s.tag, s.release_id, t.outcome
            );
        }
        for t in &r.temporary_template_tags {
            let s = &t.saved;
            let _ = write!(
                out,
                "\n- delete {}:{} on {} ({})",
                s.template_name, s.tag, s.release_id, t.outcome
            );
        }
        for t in &r.retention_tag_touches {
            let _ = write!(
                out,
                "\n- refresh {}:{} on {} ({})",
                t.template_name, t.tag, t.release_id, t.outcome
            );
        }
    }
    if !r.disabled_warm_pools.is_empty()
        || !r.candidate_pool_fences.is_empty()
        || !r.warm_pools.is_empty()
    {
        out.push_str("\nWarm pools:");
        for p in &r.disabled_warm_pools {
            let tpl = p.template_name.as_ref().map_or("-", TemplateName::as_str);
            let _ = write!(out, "\n- retire candidate {} ({tpl}): {}", p.id, p.outcome);
        }
        for f in &r.candidate_pool_fences {
            let _ = write!(
                out,
                "\n- fence candidate {} ({} {}vcpu/{}MiB): {}",
                f.template_release_id, f.template_name, f.vcpu, f.memory_mib, f.outcome,
            );
        }
        for p in &r.warm_pools {
            let s = &p.saved;
            let _ = write!(
                out,
                "\n- restore {} ({} {}vcpu/{}MiB, enabled={}): {}",
                s.id, s.template_name, s.vcpu, s.memory_mib, s.enabled, p.outcome,
            );
        }
    }
    if !r.warm_pool_policies.is_empty() {
        out.push_str("\nWarm-pool policies:");
        for p in &r.warm_pool_policies {
            let s = &p.saved;
            let _ = write!(
                out,
                "\n- {} ({}vcpu/{}MiB, enabled={}): {}",
                s.template_name, s.vcpu, s.memory_mib, s.enabled, p.outcome,
            );
        }
    }
    if !r.warnings.is_empty() {
        out.push_str("\nWarnings:");
        for w in &r.warnings {
            let _ = write!(out, "\n- {w}");
        }
    }
    out
}

impl AdminClient {
    /// Verify non-cascading `POST /warm-pools/{id}:retire` support before any
    /// rollback mutation runs (`GET` `Allow` check in `--dry-run`, returning
    /// `Ok(false)` when a `405` omits `Allow`; `:probe` fallback in live mode).
    pub(super) async fn verify_retire_endpoint(&self, dry_run: bool) -> Result<bool, CliError> {
        let budget = Duration::from_secs(30);
        tokio::time::timeout(budget, async {
            let get_url = warm_pool_retire_url(&self.base_url, Uuid::nil());
            let resp = self
                .http
                .get(get_url)
                .send()
                .await
                .map_err(|err| CliError::Transport(err.to_string()))?;
            let status = resp.status();
            if status.as_u16() == 404 {
                return Err(unsupported_retire_error("HTTP 404"));
            }
            if status.as_u16() == 405
                && let Some(allow) = resp
                    .headers()
                    .get(reqwest::header::ALLOW)
                    .and_then(|v| v.to_str().ok())
            {
                if allow
                    .split(',')
                    .any(|m| m.trim().eq_ignore_ascii_case("POST"))
                {
                    return Ok(true);
                }
                return Err(unsupported_retire_error(&format!("Allow: {allow}")));
            }
            if !status.is_success() && status.as_u16() != 405 {
                let body = resp
                    .text()
                    .await
                    .map_err(|err| CliError::Transport(err.to_string()))?;
                return Err(CliError::Api {
                    status: status.as_u16(),
                    body,
                });
            }
            if status.is_success() {
                return Ok(false);
            }
            if dry_run {
                return Ok(false);
            }
            let probe_url = format!(
                "{}{ADMIN_API_PREFIX}/warm-pools/{}:probe",
                self.base_url,
                Uuid::nil()
            );
            match self
                .send_write(self.http.post(probe_url), None, WARM_POOL_CHECK)
                .await
            {
                Ok(_) => Ok(true),
                Err(CliError::Api { status: 404, body })
                    if body.contains("unknown warm-pool action") =>
                {
                    Ok(true)
                }
                Err(CliError::Api {
                    status: 404 | 405, ..
                }) => Err(unsupported_retire_error("action route missing")),
                Err(other) => Err(other),
            }
        })
        .await
        .map_err(|_| CliError::Transport("warm-pool retire probe timed out".into()))?
    }
}

pub(super) fn unsupported_retire_error(detail: &str) -> CliError {
    CliError::Api {
        status: 405,
        body: format!(
            "server does not support POST {ADMIN_API_PREFIX}/warm-pools/{{id}}:retire ({detail}); upgrade space-api before rolling back warm pools"
        ),
    }
}
