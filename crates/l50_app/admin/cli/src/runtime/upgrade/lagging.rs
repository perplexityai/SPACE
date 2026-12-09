//! Shared runtime-node policy-lag evaluation and Admin API fence-gap
//! classification used by `runtime upgrade block` and `watch-population`.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    future::Future,
    time::Duration,
};

use comfy_table::{Table, presets::UTF8_FULL_CONDENSED};
use jiff::Timestamp;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_node_drain::V2DrainPhase;
use pplx_space_node_model::{NodeDrain, NodeDrainPhase, NodeRole};
use serde::Serialize;
use uuid::Uuid;

use super::{
    CliError, NodeConformance, NodeInventoryEntry, NodeInventorySnapshot, NodeIssue,
    NodeStatusTiming, PolicyEnvironmentState, UpgradeNodePage, UpgradeNodeStatus, UpgradePolicy,
    describe_legacy, opt_env, render_output, unhealthy_node_status_reason,
};
use crate::runtime::short_ref;

/// How far the Admin API can fence a runtime node that hasn't enforced a
/// narrowing policy change yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum LaggingNodeFenceStatus {
    DrainedOrTerminating,
    EvacuatingDrainActive,
    V2DrainPendingSeal,
    V2UndrainCancelling,
    CordonedOnly,
    UnfencedDrainSupported,
    UnfencedBuilderGap,
    UnfencedSubstrateUnsupported,
    UnfencedUnknown,
}

impl LaggingNodeFenceStatus {
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::DrainedOrTerminating => "drained_or_terminating",
            Self::EvacuatingDrainActive => "evacuating_drain_active",
            Self::V2DrainPendingSeal => "v2_drain_pending_seal",
            Self::V2UndrainCancelling => "v2_undrain_cancelling",
            Self::CordonedOnly => "cordoned_only",
            Self::UnfencedDrainSupported => "unfenced_drain_supported",
            Self::UnfencedBuilderGap => "unfenced_builder_gap",
            Self::UnfencedSubstrateUnsupported => "unfenced_substrate_unsupported",
            Self::UnfencedUnknown => "unfenced_unknown",
        }
    }

    pub(super) const fn gap_note(self, role: NodeRole) -> Option<&'static str> {
        match (self, role) {
            (Self::DrainedOrTerminating | Self::EvacuatingDrainActive, _) => None,
            (Self::V2DrainPendingSeal, _) => Some(
                "v2 drain is recorded in Postgres (`drain_engine=v2`, `drain_phase=draining`), but the node hasn't reported its activation seal yet (`drain.reported_at` unset)",
            ),
            (Self::V2UndrainCancelling, _) => Some(
                "v2 undrain cancel is still finishing on this worker (`drain_engine=v2`, `drain_phase=null`); the node isn't actively evacuating and the cluster controller may uncordon it when cancel completes, so retry `:drain` once `drain_engine` clears",
            ),
            (Self::CordonedOnly, NodeRole::Builder) => Some(
                "Kubernetes cordon sets spec.unschedulable only; space-builder-node-api Service traffic still reaches running builder DaemonSet pods and no Admin API endpoint fences builders",
            ),
            (Self::CordonedOnly, _) => Some(
                "Kubernetes cordon stops new pod scheduling only; resident VMs and pinned wakes remain active until drained via `runtime upgrade evacuate`",
            ),
            (Self::UnfencedDrainSupported, _) => Some(
                "control-plane placement doesn't exclude policy-lagging workers automatically; drain via `runtime upgrade evacuate --lagging-nodes`",
            ),
            (Self::UnfencedBuilderGap, _) => Some(
                "Admin API has no builder execution fence (`:drain` v2 refuses builders and `:cordon` doesn't remove running builder pods from `space-builder-node-api`)",
            ),
            (Self::UnfencedSubstrateUnsupported, _) => Some(
                "Direct substrate returns 501 on `:cordon` and `:drain`, and control-plane placement doesn't exclude policy-lagging nodes",
            ),
            (Self::UnfencedUnknown, _) => Some(
                "node substrate metadata unavailable; verify node fencing outside the Admin API",
            ),
        }
    }
}

impl fmt::Display for LaggingNodeFenceStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(super) struct LaggingRuntimeNode {
    pub(super) node_id: Uuid,
    pub(super) name: String,
    pub(super) role: NodeRole,
    pub(super) detail: String,
    pub(super) applied_generation: Option<u64>,
    pub(super) cordoned: Option<bool>,
    pub(super) drain_phase: Option<String>,
    pub(super) fence_status: LaggingNodeFenceStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) fence_gap: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) cordon_error: Option<String>,
}

impl LaggingRuntimeNode {
    pub(super) fn detail_with_cordon_error(&self) -> String {
        match &self.cordon_error {
            Some(err) => format!("{}; cordon failed: {err}", self.detail),
            None => self.detail.clone(),
        }
    }

    pub(super) fn to_issue(&self) -> NodeIssue {
        NodeIssue {
            node_id: self.node_id,
            name: self.name.clone(),
            role: self.role,
            detail: format!(
                "{} [{}]",
                self.detail_with_cordon_error(),
                self.fence_status
            ),
        }
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub(super) struct BlockNodesSummary {
    pub(super) expected_generation: u64,
    pub(super) blocked_policy_intact: bool,
    pub(super) generation_consistent: bool,
    pub(super) inventory_consistent: bool,
    pub(super) evidence_consistent: bool,
    pub(super) worker_nodes: usize,
    pub(super) builder_nodes: usize,
    pub(super) cluster_nodes: usize,
    pub(super) converged_runtime_nodes: usize,
    pub(super) lagging_nodes: Vec<LaggingRuntimeNode>,
    pub(super) legacy_unbound_nodes: Vec<NodeIssue>,
}

impl BlockNodesSummary {
    pub(super) const fn scan_consistent(&self) -> bool {
        self.generation_consistent && self.inventory_consistent && self.evidence_consistent
    }

    pub(super) fn converged(&self, require_legacy_refused: bool) -> bool {
        self.blocked_policy_intact
            && self.scan_consistent()
            && self.worker_nodes > 0
            && self.lagging_nodes.is_empty()
            && (!require_legacy_refused || self.legacy_unbound_nodes.is_empty())
    }
}

pub(super) fn dedup_environments(envs: &[EnvironmentReference]) -> Vec<EnvironmentReference> {
    let mut seen = BTreeSet::new();
    envs.iter()
        .copied()
        .filter(|env| seen.insert(*env))
        .collect()
}

pub(super) fn is_active_allowed_default(
    policy: &UpgradePolicy,
    target: EnvironmentReference,
) -> bool {
    policy.default_environment_ref == Some(target)
        && policy
            .entry(target)
            .is_some_and(|e| e.state == PolicyEnvironmentState::Allowed && !e.memory_retired)
}

pub(super) fn validate_active_target_default(
    target: Option<EnvironmentReference>,
    policy: &UpgradePolicy,
    context: &str,
) -> Result<(), String> {
    if let Some(target_env) = target
        && !is_active_allowed_default(policy, target_env)
    {
        return Err(format!(
            "target environment {target_env} must be the `allowed` non-retired cluster default before {context} (current default: {})",
            opt_env(policy.default_environment_ref)
        ));
    }
    Ok(())
}

fn classify_fence_status(
    role: NodeRole,
    entry: Option<&NodeInventoryEntry>,
) -> LaggingNodeFenceStatus {
    let Some(entry) = entry else {
        return LaggingNodeFenceStatus::UnfencedUnknown;
    };
    let Some(managed_by) = entry.managed_by else {
        return match role {
            NodeRole::Builder => LaggingNodeFenceStatus::UnfencedBuilderGap,
            NodeRole::Worker | NodeRole::Cluster => LaggingNodeFenceStatus::UnfencedUnknown,
        };
    };
    if !managed_by.has_node_drain_reconciler() {
        return LaggingNodeFenceStatus::UnfencedSubstrateUnsupported;
    }
    // `BuilderApi::build_template` and `build-manager`'s `start_build` don't
    // inspect `node.drain_phase`, and `space-builder-node-api` Service traffic
    // keeps reaching running builder DaemonSet pods even when cordoned or under
    // a v1 drain, so builders always retain their Admin API fence gap.
    if role == NodeRole::Builder {
        return if entry.cordoned == Some(true) {
            LaggingNodeFenceStatus::CordonedOnly
        } else {
            LaggingNodeFenceStatus::UnfencedBuilderGap
        };
    }
    let drain = NodeDrain::from_columns(
        entry.drain_engine.as_deref(),
        entry.drain_phase.as_deref(),
        entry.drain_mode.map(|m| m.as_str()),
    );
    match drain {
        Some(NodeDrain::V2 {
            phase: V2DrainPhase::Cancelling,
        }) => LaggingNodeFenceStatus::V2UndrainCancelling,
        Some(d)
            if matches!(
                d.phase(),
                Some(NodeDrainPhase::Drained | NodeDrainPhase::Terminating)
            ) =>
        {
            LaggingNodeFenceStatus::DrainedOrTerminating
        }
        Some(NodeDrain::V2 {
            phase: V2DrainPhase::Draining,
        }) if entry
            .drain
            .as_ref()
            .and_then(|d| d.reported_at.as_deref())
            .is_none() =>
        {
            LaggingNodeFenceStatus::V2DrainPendingSeal
        }
        Some(d) if d.refuses_activations() => LaggingNodeFenceStatus::EvacuatingDrainActive,
        _ if entry.cordoned == Some(true) => LaggingNodeFenceStatus::CordonedOnly,
        _ => LaggingNodeFenceStatus::UnfencedDrainSupported,
    }
}

pub(super) fn evaluate_block_nodes(
    blocked_environments: &[EnvironmentReference],
    expected_generation: u64,
    dry_run: bool,
    policy: &UpgradePolicy,
    node_pages: &[UpgradeNodePage],
    node_snapshot: &NodeInventorySnapshot,
    now: Timestamp,
) -> BlockNodesSummary {
    // In `--dry-run`, environments still executing in live cluster policy remain
    // on healthy nodes' allowlists until the live block runs; already-stopped
    // environments (`blocked`, or `unset` under a cluster default) must already be absent.
    let enforced_blocked: Vec<EnvironmentReference> = if dry_run {
        blocked_environments
            .iter()
            .copied()
            .filter(|&env| !(policy.default_environment_ref.is_none() || policy.executes(env)))
            .collect()
    } else {
        blocked_environments.to_vec()
    };

    let blocked_policy_intact = dry_run
        || blocked_environments.iter().all(|&env| {
            policy
                .entry(env)
                .is_some_and(|e| e.state == PolicyEnvironmentState::Blocked)
        });
    let generation_consistent = policy.generation >= expected_generation
        && node_pages
            .iter()
            .all(|page| page.generation == policy.generation);
    let mut summary = BlockNodesSummary {
        expected_generation,
        blocked_policy_intact,
        generation_consistent,
        inventory_consistent: true,
        evidence_consistent: true,
        ..Default::default()
    };
    let mut paged_runtime_nodes = BTreeMap::new();

    for node in node_pages.iter().flat_map(|page| &page.nodes) {
        match node.role {
            NodeRole::Worker => summary.worker_nodes += 1,
            NodeRole::Builder => summary.builder_nodes += 1,
            NodeRole::Cluster => summary.cluster_nodes += 1,
        }
        if !node.is_runtime_node() {
            continue;
        }
        paged_runtime_nodes.insert(node.node_id, node.role);
        let timing = node_snapshot.timings.get(&node.node_id);
        let inv_entry = node_snapshot.entries.get(&node.node_id);
        if timing
            .and_then(|t| t.execution_inventory.as_ref())
            .is_some_and(|inv| inv.policy != node.enforced)
        {
            summary.evidence_consistent = false;
        }

        let legacy_refused_ok = !node.allows_revoked_legacy_unbound
            && node
                .enforced
                .as_ref()
                .is_some_and(|p| p.legacy_unbound_allowed == Some(false));
        if !legacy_refused_ok {
            let detail = if node.allows_revoked_legacy_unbound {
                "allows revoked legacy unbound work".to_string()
            } else {
                let state = node
                    .enforced
                    .as_ref()
                    .and_then(|p| p.legacy_unbound_allowed);
                format!(
                    "enforced legacy_unbound_allowed is {}",
                    describe_legacy(state)
                )
            };
            summary
                .legacy_unbound_nodes
                .push(NodeIssue::from_node(node, detail));
        }

        if let Some(lag_reason) = node_lag_reason(
            node,
            timing,
            now,
            expected_generation,
            dry_run,
            &enforced_blocked,
        ) {
            let fence_status = classify_fence_status(node.role, inv_entry);
            let fence_gap = fence_status.gap_note(node.role).map(str::to_string);
            summary.lagging_nodes.push(LaggingRuntimeNode {
                node_id: node.node_id,
                name: node.display_name(),
                role: node.role,
                detail: lag_reason,
                applied_generation: node.applied_generation,
                cordoned: inv_entry.and_then(|e| e.cordoned),
                drain_phase: inv_entry.and_then(|e| e.drain_phase.clone()),
                fence_status,
                fence_gap,
                cordon_error: None,
            });
        } else {
            summary.converged_runtime_nodes += 1;
        }
    }

    summary.inventory_consistent = paged_runtime_nodes == node_snapshot.runtime_nodes;
    summary
}

fn node_lag_reason(
    node: &UpgradeNodeStatus,
    timing: Option<&NodeStatusTiming>,
    now: Timestamp,
    expected_generation: u64,
    dry_run: bool,
    enforced_blocked: &[EnvironmentReference],
) -> Option<String> {
    if let Some(reason) = unhealthy_node_status_reason(node, timing, now) {
        return Some(reason);
    }
    if !dry_run {
        match node.applied_generation {
            None => return Some("cluster policy not applied yet".to_string()),
            Some(generation) if generation < expected_generation => {
                return Some(format!(
                    "applied generation {generation} lags blocked generation {expected_generation}"
                ));
            }
            Some(_) => {}
        }
    }
    if node.conformance != NodeConformance::Conforms || node.applied_current != Some(true) {
        return Some(node.non_conformance_detail());
    }
    let Some(enforced) = node.enforced.as_ref() else {
        return Some("enforced policy not reported".to_string());
    };
    let still_allowed: Vec<String> = enforced_blocked
        .iter()
        .filter(|env| {
            enforced.allowed_environment_references.contains(env)
                || node
                    .executes_outside_policy
                    .iter()
                    .any(|raw| raw == &env.to_string())
        })
        .map(|env| short_ref(&env.to_string()))
        .collect();
    (!still_allowed.is_empty()).then(|| {
        format!(
            "enforced allowlist still permits {}",
            still_allowed.join(", ")
        )
    })
}

pub(super) fn collect_node_scan_consistency_failures(
    nodes: &BlockNodesSummary,
    command_name: &str,
    gate_failures: &mut Vec<String>,
) {
    if !nodes.generation_consistent {
        gate_failures.push(format!(
            "policy generation changed across runtime-environment node pages; re-run `{command_name}`"
        ));
    }
    if !nodes.inventory_consistent {
        gate_failures.push(format!(
            "runtime node inventory changed between `/nodes` and `/runtime-environments/nodes`; re-run `{command_name}`"
        ));
    }
    if !nodes.evidence_consistent {
        gate_failures.push(format!(
            "runtime node policy evidence changed during verification; re-run `{command_name}`"
        ));
    }
    if nodes.worker_nodes == 0 {
        gate_failures.push("no worker nodes registered in cluster".to_string());
    }
}

pub(super) fn summarize_fence_gaps(
    lagging: &[LaggingRuntimeNode],
    policy: Option<&UpgradePolicy>,
) -> Vec<String> {
    let mut gaps = BTreeSet::new();
    for node in lagging {
        if let Some(gap) = &node.fence_gap {
            gaps.insert(gap.clone());
        }
    }
    if policy.is_some_and(|p| p.legacy_unbound_allowed != Some(false)) {
        gaps.insert(
            "cluster legacy_unbound_allowed isn't `false`; Admin API exposes no endpoint to revoke legacy unbound execution"
                .to_string(),
        );
    }
    gaps.into_iter().collect()
}

pub(super) fn parse_duration(raw: &str) -> Result<Duration, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("duration must not be empty".to_string());
    }
    let (digits, scale_ms) = if let Some(v) = trimmed.strip_suffix("ms") {
        (v, 1u64)
    } else if let Some(v) = trimmed.strip_suffix('s') {
        (v, 1_000)
    } else if let Some(v) = trimmed.strip_suffix('m') {
        (v, 60_000)
    } else if let Some(v) = trimmed.strip_suffix('h') {
        (v, 3_600_000)
    } else {
        (trimmed, 1_000)
    };
    let value = digits.parse::<u64>().map_err(|_| {
        format!(
            "invalid duration {raw:?}; expected non-negative integer with optional ms/s/m/h suffix"
        )
    })?;
    value
        .checked_mul(scale_ms)
        .map(Duration::from_millis)
        .ok_or_else(|| format!("duration {raw:?} overflows u64 milliseconds"))
}

pub(super) fn parse_positive_duration(raw: &str) -> Result<Duration, String> {
    let parsed = parse_duration(raw)?;
    if parsed.is_zero() {
        return Err("duration must be greater than zero".to_string());
    }
    Ok(parsed)
}

/// Execute one poll step within an end-to-end `deadline`. When `deadline` is
/// `None` (`--dry-run` or `0s` single-shot checks), `fut` runs under the
/// client's standard 30-second HTTP timeout. When `Some`, `fut` is capped to
/// the remaining wall-clock budget and returns `Ok(None)` if `deadline` has
/// already elapsed or expires mid-flight.
pub(super) async fn poll_until_deadline<T, F>(
    deadline: Option<tokio::time::Instant>,
    fut: F,
) -> Result<Option<T>, CliError>
where
    F: Future<Output = Result<T, CliError>>,
{
    let Some(deadline) = deadline else {
        return fut.await.map(Some);
    };
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    if remaining.is_zero() {
        return Ok(None);
    }
    match tokio::time::timeout(remaining, fut).await {
        Ok(result) => result.map(Some),
        Err(_) => Ok(None),
    }
}

pub(super) fn finish_upgrade_gate<T: Serialize>(
    report: &T,
    ok: bool,
    allow_incomplete: bool,
    json: bool,
    render_text: fn(&T) -> String,
    summary: impl FnOnce() -> String,
) -> Result<String, CliError> {
    let rendered = render_output(report, json, render_text)?;
    if ok || allow_incomplete {
        Ok(rendered)
    } else {
        Err(CliError::Preflight {
            output: rendered,
            summary: summary(),
        })
    }
}

pub(super) fn new_condensed_table(headers: &[&str]) -> Table {
    let mut table = Table::new();
    table.load_style(UTF8_FULL_CONDENSED);
    table.set_header(headers.to_vec());
    table
}

pub(super) fn append_titled_list(out: &mut String, title: &str, items: &[String]) {
    if !items.is_empty() {
        out.push_str(&format!("\n{title}:"));
        for item in items {
            out.push_str(&format!("\n- {item}"));
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum BlockEnvironmentOutcome {
    AlreadyBlocked,
    BlockedCleanly,
    BlockedWithStrand,
    WouldBlockCleanly,
    WouldBlockWithStrand,
    RequiresStrand,
    Failed,
}

impl BlockEnvironmentOutcome {
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::AlreadyBlocked => "already_blocked",
            Self::BlockedCleanly => "blocked_cleanly",
            Self::BlockedWithStrand => "blocked_with_strand",
            Self::WouldBlockCleanly => "would_block_cleanly",
            Self::WouldBlockWithStrand => "would_block_with_strand",
            Self::RequiresStrand => "requires_strand",
            Self::Failed => "failed",
        }
    }
}

impl fmt::Display for BlockEnvironmentOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
