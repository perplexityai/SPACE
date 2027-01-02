//! Shared runtime-node policy-lag evaluation and Admin API fence-gap
//! classification used by `runtime upgrade block` and `watch-population`.
use super::{
    CliError, NodeConformance, NodeInventoryEntry, NodeInventorySnapshot, NodeIssue,
    NodeStatusTiming, PolicyEnvironmentState, UpgradeNodePage, UpgradeNodeStatus, UpgradePolicy,
    describe_legacy, opt_env, render_output, unhealthy_node_status_reason,
};
use crate::runtime::short_ref;
use comfy_table::{Table, presets::UTF8_FULL_CONDENSED};
use jiff::Timestamp;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_node_drain::V2DrainPhase;
use pplx_space_node_model::{NodeDrain, NodeDrainPhase, NodeManagedBy, NodeRole};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    time::Duration,
};
use uuid::Uuid;
/// How far the Admin API can fence a runtime node that hasn't enforced a
/// narrowing policy change yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum LaggingNodeFenceStatus {
    DrainedOrTerminating,
    EvacuatingDrainActive,
    V2DrainSealedHolding,
    V2DrainHoldExpiredAwaitingEvacuation,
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
            Self::V2DrainSealedHolding => "v2_drain_sealed_holding",
            Self::V2DrainHoldExpiredAwaitingEvacuation => {
                "v2_drain_hold_expired_awaiting_evacuation"
            }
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
            (Self::V2DrainSealedHolding, _) => Some(
                "v2 drain is sealed (refuses new activations), but its hold window is still open and resident VMs remain running until the deadline passes or the hold is shortened",
            ),
            (Self::V2DrainHoldExpiredAwaitingEvacuation, _) => Some(
                "v2 drain hold deadline has expired, but the last worker report still shows wait=hold; awaiting updated evacuation evidence",
            ),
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
                "Kubernetes cordon stops new pod scheduling only; resident VMs remain active until drained (`space-admin-cli drain-node <node-id>` [--forced] for v1, or the v2 Admin API `:drain` procedure with `engine: v2` and `hold_seconds` in `docs/troubleshooting.md`)",
            ),
            (Self::UnfencedDrainSupported, _) => Some(
                "control-plane placement doesn't exclude policy-lagging workers automatically; drain via `space-admin-cli drain-node <node-id>` [--forced] for v1, or the v2 Admin API `:drain` procedure with `engine: v2` and `hold_seconds` in `docs/troubleshooting.md`",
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
        let detail = format!(
            "{} [{}]",
            self.detail_with_cordon_error(),
            self.fence_status.as_str()
        );
        NodeIssue {
            node_id: self.node_id,
            name: self.name.clone(),
            role: self.role,
            detail,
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
    now: Timestamp,
) -> LaggingNodeFenceStatus {
    let Some(entry) = entry else {
        return LaggingNodeFenceStatus::UnfencedUnknown;
    };
    let Some(managed_by) = entry
        .managed_by
        .as_deref()
        .and_then(|s| NodeManagedBy::parse(s).ok())
    else {
        return match role {
            NodeRole::Builder => LaggingNodeFenceStatus::UnfencedBuilderGap,
            NodeRole::Worker | NodeRole::Cluster => LaggingNodeFenceStatus::UnfencedUnknown,
        };
    };
    if !managed_by.has_node_drain_reconciler() {
        return LaggingNodeFenceStatus::UnfencedSubstrateUnsupported;
    }
    // BuilderApi/build-manager don't inspect drain_phase or remove DaemonSet pods on cordon.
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
        entry.drain_mode.as_deref(),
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
        }) => match entry.drain.as_ref() {
            Some(d) if d.reported_at.is_some() => {
                let dl = d
                    .deadline
                    .as_deref()
                    .and_then(|ts| ts.parse::<Timestamp>().ok());
                let wait_hold = d.pending.iter().any(|p| p.wait == "hold");
                if dl.is_some_and(|t| t > now) || (dl.is_none() && wait_hold) {
                    LaggingNodeFenceStatus::V2DrainSealedHolding
                } else if wait_hold {
                    LaggingNodeFenceStatus::V2DrainHoldExpiredAwaitingEvacuation
                } else {
                    LaggingNodeFenceStatus::EvacuatingDrainActive
                }
            }
            _ => LaggingNodeFenceStatus::V2DrainPendingSeal,
        },
        Some(NodeDrain::Unknown) => LaggingNodeFenceStatus::UnfencedUnknown,
        Some(d) if d.refuses_activations() => LaggingNodeFenceStatus::EvacuatingDrainActive,
        _ if entry.cordoned == Some(true) => LaggingNodeFenceStatus::CordonedOnly,
        _ => LaggingNodeFenceStatus::UnfencedDrainSupported,
    }
}
#[allow(
    clippy::too_many_arguments,
    reason = "pure evaluation helper combining separate policy, node-page, inventory-snapshot, and clock inputs across block and watch-population"
)]
pub(super) fn evaluate_block_nodes(
    confirmed_blocked: &[EnvironmentReference],
    unconfirmed_blocked: &[EnvironmentReference],
    expected_generation: u64,
    dry_run: bool,
    policy: &UpgradePolicy,
    node_pages: &[UpgradeNodePage],
    node_snapshot: &NodeInventorySnapshot,
    now: Timestamp,
) -> BlockNodesSummary {
    // In `--dry-run`, environments still executing in live cluster policy remain on healthy nodes' allowlists.
    let enforced_blocked: Vec<EnvironmentReference> = if dry_run {
        confirmed_blocked
            .iter()
            .copied()
            .filter(|&env| !(policy.default_environment_ref.is_none() || policy.executes(env)))
            .collect()
    } else {
        let mut envs = confirmed_blocked.to_vec();
        envs.extend(unconfirmed_blocked.iter().copied().filter(|&env| {
            policy
                .entry(env)
                .is_some_and(|e| e.state == PolicyEnvironmentState::Blocked)
        }));
        dedup_environments(&envs)
    };
    let blocked_policy_intact = dry_run
        || confirmed_blocked.iter().all(|&env| {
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
        let legacy_state = node
            .enforced
            .as_ref()
            .and_then(|p| p.legacy_unbound_allowed);
        if node.allows_revoked_legacy_unbound || legacy_state != Some(false) {
            let detail = if node.allows_revoked_legacy_unbound {
                "allows revoked legacy unbound work".into()
            } else {
                format!(
                    "enforced legacy_unbound_allowed is {}",
                    describe_legacy(legacy_state)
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
            let fence_status = classify_fence_status(node.role, inv_entry, now);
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
            None => return Some("cluster policy not applied yet".into()),
            Some(g) if g < expected_generation => {
                return Some(format!(
                    "applied generation {g} lags blocked generation {expected_generation}"
                ));
            }
            Some(_) => {}
        }
    }
    if node.conformance != NodeConformance::Conforms || node.applied_current != Some(true) {
        return Some(node.non_conformance_detail());
    }
    let Some(enforced) = node.enforced.as_ref() else {
        return Some("enforced policy not reported".into());
    };
    let still_allowed: Vec<String> = enforced_blocked
        .iter()
        .filter(|env| {
            enforced.allowed_environment_references.contains(env)
                || node
                    .executes_outside_policy
                    .iter()
                    .any(|r| r == &env.to_string())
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
    let checks = [
        (
            nodes.generation_consistent,
            "policy generation changed across runtime-environment node pages",
        ),
        (
            nodes.inventory_consistent,
            "runtime node inventory changed between `/nodes` and `/runtime-environments/nodes`",
        ),
        (
            nodes.evidence_consistent,
            "runtime node policy evidence changed during verification",
        ),
    ];
    for (ok, msg) in checks {
        if !ok {
            gate_failures.push(format!("{msg}; re-run `{command_name}`"));
        }
    }
    if nodes.worker_nodes == 0 {
        gate_failures.push("no worker nodes registered in cluster".into());
    }
}
pub(super) fn summarize_fence_gaps(
    lagging: &[LaggingRuntimeNode],
    policy: Option<&UpgradePolicy>,
) -> Vec<String> {
    let mut gaps: BTreeSet<String> = lagging.iter().filter_map(|n| n.fence_gap.clone()).collect();
    if policy.is_some_and(|p| p.legacy_unbound_allowed != Some(false)) {
        gaps.insert("cluster legacy_unbound_allowed isn't `false`; Admin API exposes no endpoint to revoke legacy unbound execution".into());
    }
    gaps.into_iter().collect()
}
pub(super) fn parse_duration(raw: &str) -> Result<Duration, String> {
    let t = raw.trim();
    if t.is_empty() {
        return Err("duration must not be empty".into());
    }
    let (digits, scale_ms) = t
        .strip_suffix("ms")
        .map(|v| (v, 1u64))
        .or_else(|| t.strip_suffix('s').map(|v| (v, 1_000)))
        .or_else(|| t.strip_suffix('m').map(|v| (v, 60_000)))
        .or_else(|| t.strip_suffix('h').map(|v| (v, 3_600_000)))
        .unwrap_or((t, 1_000));
    let v = digits.parse::<u64>().map_err(|_| {
        format!(
            "invalid duration {raw:?}; expected non-negative integer with optional ms/s/m/h suffix"
        )
    })?;
    v.checked_mul(scale_ms)
        .map(Duration::from_millis)
        .ok_or_else(|| format!("duration {raw:?} overflows u64 milliseconds"))
}
pub(super) fn parse_positive_duration(raw: &str) -> Result<Duration, String> {
    let parsed = parse_duration(raw)?;
    if parsed.is_zero() {
        return Err("duration must be greater than zero".into());
    }
    Ok(parsed)
}
pub(super) async fn poll_until_deadline<T, F: Future<Output = Result<T, CliError>>>(
    deadline: Option<tokio::time::Instant>,
    fut: F,
) -> Result<Option<T>, CliError> {
    let Some(deadline) = deadline else {
        return fut.await.map(Some);
    };
    let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
    if rem.is_zero() {
        return Ok(None);
    }
    match tokio::time::timeout(rem, fut).await {
        Ok(res) => res.map(Some),
        Err(_) => Ok(None),
    }
}
pub(super) async fn sleep_until_next_poll(
    deadline: tokio::time::Instant,
    poll_interval: Duration,
) -> bool {
    let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
    let wait = rem.min(poll_interval);
    if !wait.is_zero() {
        tokio::time::sleep(wait).await;
    }
    let after = deadline.saturating_duration_since(tokio::time::Instant::now());
    if after < poll_interval {
        if !after.is_zero() {
            tokio::time::sleep(after).await;
        }
        true
    } else {
        false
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
