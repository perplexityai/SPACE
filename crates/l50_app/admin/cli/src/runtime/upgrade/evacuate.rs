//! `space-admin-cli runtime upgrade evacuate`: Admin-API-only node-drain
//! evacuation (`/admin/api/v1/nodes/{node}:drain`) across targeted or
//! policy-lagging worker nodes.

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
    time::Duration,
};

use clap::ValueEnum;
use futures_util::StreamExt;
use pplx_space_admin_protocol::DrainRequest;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_node_drain::NodeDrainEngine;
use pplx_space_node_model::{NodeAddress, NodeDrainMode, NodeDrainPhase, NodeRole};
use serde::Serialize;
use uuid::Uuid;

use super::{
    AdminClient, CliError, ClusterIdentity, NodeInventoryEntry, NodeInventorySnapshot,
    PolicyEnvironmentState, UpgradePolicy, advance_eval_now, append_titled_list,
    finish_upgrade_gate,
    lagging::{
        collect_node_scan_consistency_failures, dedup_environments, evaluate_block_nodes,
        validate_active_target_default,
    },
    new_condensed_table, opt_env, parse_positive_duration, poll_until_deadline,
};
use crate::admin_client::action_url;

pub(super) mod plan;
mod render;
mod wait;
use plan::{
    DrainExpectation, EvacuateNodeOutcome, PlannedDrainStep, drain_engine_label,
    entry_drain_engine, is_drainable_worker, is_v1_refused_while_v2_enabled, parse_hold_duration,
    parse_post_action_phase, plan_node_drain, resolve_inventory_node, supports_cordon_or_drain,
};
use render::render_evacuate_report;
use wait::{ReconcileCtx, RepairedCordonState, WaveWaitCtx};

/// Exceeds the server's 30-second v2 stopped-sandbox preview budget so a slow
/// admission check returns its HTTP response instead of timing out client-side.
const DRAIN_REQUEST_TIMEOUT: Duration = Duration::from_secs(65);

#[derive(clap::Args)]
pub(crate) struct RuntimeUpgradeEvacuateArgs {
    /// Node UUID, >=4-char UUID prefix, k8s node name, or IP address to drain (repeatable).
    #[arg(long = "node", value_name = "NODE")]
    pub(crate) nodes: Vec<String>,
    /// Select worker nodes currently lagging cluster runtime-environment policy.
    #[arg(long)]
    pub(crate) lagging_nodes: bool,
    /// Select every registered worker node on a drain-capable substrate.
    #[arg(long, conflicts_with_all = ["nodes", "lagging_nodes"])]
    pub(crate) all_workers: bool,
    /// Vulnerable environment required to be `blocked` before live evacuation (repeatable).
    #[arg(long = "environment", value_name = "ENVIRONMENT")]
    pub(crate) environments: Vec<EnvironmentReference>,
    /// Safe target environment expected to be the `allowed` cluster default.
    #[arg(long, value_name = "ENVIRONMENT")]
    pub(crate) target: Option<EnvironmentReference>,
    /// Drain engine (`v1` or `v2`); auto-detects when omitted.
    #[arg(long, value_enum)]
    pub(crate) engine: Option<EvacuateDrainEngineArg>,
    /// Start gentle v1 drains (`mode=gentle`) instead of immediate forced evacuation.
    #[arg(long, conflicts_with = "hold")]
    pub(crate) gentle: bool,
    /// Hold window in whole seconds for v2 drains (`0s` suspends running sandboxes at once).
    /// On an active v2 drain, the deadline is measured from the original drain start, so an
    /// existing hold can only be shortened and a positive duration may leave no time remaining.
    #[arg(long, value_name = "DURATION", value_parser = parse_hold_duration)]
    pub(crate) hold: Option<Duration>,
    /// Set `replace_after_terminate=false` on drain requests (409s if an active drain disagrees).
    #[arg(long)]
    pub(crate) no_replace_after_terminate: bool,
    /// Cordon drain-capable nodes via `:cordon` if `:drain` is refused.
    #[arg(long)]
    pub(crate) cordon_fallback: bool,
    /// Maximum concurrent `:drain` requests per wave.
    #[arg(long, value_name = "N", default_value_t = NonZeroUsize::new(4).expect("4 is non-zero"))]
    pub(crate) max_parallel: NonZeroUsize,
    /// Wait up to this duration per wave for targeted nodes to reach `drained` or `terminating`.
    #[arg(long, value_name = "DURATION", value_parser = parse_positive_duration)]
    pub(crate) wait_timeout: Option<Duration>,
    /// Delay between node drain status polls when `--wait-timeout` is set.
    #[arg(long, value_name = "DURATION", default_value = "5s", value_parser = parse_positive_duration)]
    pub(crate) poll_interval: Duration,
    /// Exit 0 even when drain or wait gates fail.
    #[arg(long)]
    pub(crate) report_only: bool,
    /// Preview `/nodes/{node}:drain` actions without mutating cluster state.
    #[arg(long)]
    pub(crate) dry_run: bool,
    /// Emit structured JSON instead of a formatted report.
    #[arg(long)]
    pub(crate) json: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum EvacuateDrainEngineArg {
    V1,
    V2,
}

impl EvacuateDrainEngineArg {
    pub(crate) const fn as_engine(self) -> NodeDrainEngine {
        match self {
            Self::V1 => NodeDrainEngine::V1,
            Self::V2 => NodeDrainEngine::V2,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
struct EvacuateNodeReport {
    node_id: Uuid,
    name: String,
    role: NodeRole,
    #[serde(skip_serializing_if = "Option::is_none")]
    engine: Option<NodeDrainEngine>,
    outcome: EvacuateNodeOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    drain_phase: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    detail: Option<String>,
}

impl EvacuateNodeReport {
    fn for_entry(
        entry: &NodeInventoryEntry,
        engine: Option<NodeDrainEngine>,
        outcome: EvacuateNodeOutcome,
        drain_phase: Option<String>,
        detail: Option<String>,
    ) -> Self {
        Self {
            node_id: entry.id,
            name: entry.display_name(),
            role: entry.role,
            engine,
            outcome,
            drain_phase,
            detail,
        }
    }
    fn needs_drain_wait(&self) -> bool {
        matches!(
            self.outcome,
            EvacuateNodeOutcome::AlreadyDraining
                | EvacuateNodeOutcome::StartedDrain
                | EvacuateNodeOutcome::EscalatedDrain
        ) || (self.outcome == EvacuateNodeOutcome::RepairedCordon
            && self.drain_phase.as_deref() == Some(NodeDrainPhase::Draining.as_str()))
    }

    fn is_settled_drain(&self) -> bool {
        matches!(
            self.outcome,
            EvacuateNodeOutcome::AlreadyDrained
                | EvacuateNodeOutcome::AlreadyTerminating
                | EvacuateNodeOutcome::Drained
        ) || (self.outcome == EvacuateNodeOutcome::RepairedCordon && !self.needs_drain_wait())
    }
}

#[derive(Clone, Copy)]
struct NodeTimingsSample<'a> {
    snapshot: &'a NodeInventorySnapshot,
    response_now: jiff::Timestamp,
    timings_instant: tokio::time::Instant,
}

#[derive(Clone, Copy)]
struct EvacuateContainmentSpec<'a> {
    environments: &'a [EnvironmentReference],
    target: Option<EnvironmentReference>,
    lagging_scan_generation: Option<u64>,
    lagging_selected: Option<&'a BTreeSet<Uuid>>,
    cluster: &'a ClusterIdentity,
}

#[derive(Debug, Serialize)]
struct EvacuateReport {
    evacuated: bool,
    dry_run: bool,
    cluster_id: Uuid,
    cluster_name: String,
    policy_generation: u64,
    default_environment_ref: Option<EnvironmentReference>,
    selected_nodes: usize,
    waves: usize,
    nodes: Vec<EvacuateNodeReport>,
    warnings: Vec<String>,
    gate_failures: Vec<String>,
}

impl AdminClient {
    pub(super) async fn upgrade_evacuate_command(
        &self,
        args: RuntimeUpgradeEvacuateArgs,
    ) -> Result<String, CliError> {
        if !args.all_workers && !args.lagging_nodes && args.nodes.is_empty() {
            return Err(CliError::Argument(
                "pass at least one target selector: --node <NODE>, --lagging-nodes, or --all-workers"
                    .to_string(),
            ));
        }
        if args.hold.is_some() && args.engine == Some(EvacuateDrainEngineArg::V1) {
            return Err(CliError::Argument(
                "--hold applies only to drain engine v2".to_string(),
            ));
        }
        if args.gentle && args.engine == Some(EvacuateDrainEngineArg::V2) {
            return Err(CliError::Argument(
                "--gentle applies only to v1 drains; pass --hold <DURATION> for v2 drains"
                    .to_string(),
            ));
        }
        let environments = dedup_environments(&args.environments);
        if let Some(target) = args.target
            && environments.contains(&target)
        {
            return Err(CliError::Argument(format!(
                "--target {target} must not appear in --environment"
            )));
        }

        let cluster = self.fetch_cluster_identity().await?;
        let mut policy = self.fetch_upgrade_policy().await?;
        let mut warnings = Vec::new();
        let mut gate_failures = Vec::new();
        validate_evacuate_policy_guards(
            &environments,
            args.target,
            &policy,
            args.dry_run,
            &mut warnings,
            &mut gate_failures,
        )?;

        let (mut node_snapshot, response_now, timings_instant) =
            self.fetch_upgrade_node_timings().await?;

        let mut target_ids: Vec<Uuid> = Vec::new();
        let mut push_unique = |id: Uuid| {
            if !target_ids.contains(&id) {
                target_ids.push(id);
            }
        };

        let mut lagging_scan_generation = None;
        let mut lagging_selected: Option<BTreeSet<Uuid>> = None;
        let mut ip_selected_nodes = BTreeSet::new();
        if args.all_workers {
            for entry in node_snapshot.entries.values() {
                if is_drainable_worker(entry) {
                    push_unique(entry.id);
                }
            }
            if target_ids.is_empty() {
                gate_failures
                    .push("no drain-capable worker nodes registered in cluster".to_string());
            }
        } else {
            for raw_node in &args.nodes {
                let id = resolve_inventory_node(raw_node, &node_snapshot.entries)?;
                if raw_node.trim().parse::<NodeAddress>().is_ok() {
                    ip_selected_nodes.insert(id);
                }
                push_unique(id);
            }
            if args.lagging_nodes {
                lagging_scan_generation = Some(policy.generation);
                let node_pages = self.fetch_upgrade_node_pages().await?;
                let eval_now = advance_eval_now(response_now, timings_instant.elapsed());
                let block_nodes = evaluate_block_nodes(
                    &environments,
                    &[],
                    policy.generation,
                    args.dry_run,
                    &policy,
                    &node_pages,
                    &node_snapshot,
                    eval_now,
                );
                let before_scan = gate_failures.len();
                collect_node_scan_consistency_failures(
                    &block_nodes,
                    "runtime upgrade evacuate",
                    &mut gate_failures,
                );
                if args.dry_run || gate_failures.len() == before_scan {
                    let mut auto_workers = BTreeSet::new();
                    for lagging in &block_nodes.lagging_nodes {
                        if lagging.role == NodeRole::Worker {
                            auto_workers.insert(lagging.node_id);
                            push_unique(lagging.node_id);
                        } else {
                            warnings.push(format!(
                                "skipping lagging {} {} [{}]: worker evacuation doesn't fence builder DaemonSet builds",
                                lagging.role, lagging.name, lagging.node_id
                            ));
                        }
                    }
                    lagging_selected = Some(auto_workers);
                }
            }
        }

        self.verify_cluster_unchanged(&cluster, "evacuate target selection")
            .await?;

        let initial_entries = node_snapshot.entries.clone();
        let max_parallel = args.max_parallel.get();
        let total_targets = target_ids.len();
        let mut node_reports = Vec::with_capacity(total_targets);
        let mut waves = 0usize;
        let mut pre_wave_failed = false;
        let mut any_wave_repaired_cordon = false;
        let mut prior_wave_report_count = 0usize;

        let containment = EvacuateContainmentSpec {
            environments: &environments,
            target: args.target,
            lagging_scan_generation,
            lagging_selected: lagging_selected.as_ref(),
            cluster: &cluster,
        };
        let mut repaired_cordons: BTreeMap<Uuid, RepairedCordonState> = BTreeMap::new();
        let wait_expectation = DrainExpectation {
            engine: args
                .engine
                .map(EvacuateDrainEngineArg::as_engine)
                .or_else(|| args.hold.map(|_| NodeDrainEngine::V2)),
            required_v1_mode: (!args.gentle
                && args.engine != Some(EvacuateDrainEngineArg::V2)
                && args.hold.is_none())
            .then_some(NodeDrainMode::Forced),
            no_replace_after_terminate: args.no_replace_after_terminate,
        };
        if args.dry_run || gate_failures.is_empty() {
            for (wave_idx, chunk) in target_ids.chunks(max_parallel).enumerate() {
                if !args.dry_run {
                    if let Err(reason) = self
                        .refresh_live_wave_state(
                            containment,
                            &mut policy,
                            &mut node_snapshot,
                            &node_reports,
                            &mut warnings,
                        )
                        .await
                    {
                        pre_wave_failed = true;
                        let remaining = total_targets.saturating_sub(wave_idx * max_parallel);
                        let msg = format!(
                            "stopped before wave {} because {reason}; {remaining} remaining target node(s) were not started",
                            wave_idx + 1
                        );
                        warnings.push(msg.clone());
                        gate_failures.push(msg);
                        break;
                    }
                    // Apply the barrier to earlier waves using the refreshed inventory
                    // before submitting the next wave's drains.
                    if !node_reports.is_empty() {
                        let ctx =
                            ReconcileCtx::simple(wait_expectation, false, &mut repaired_cordons);
                        let (any_draining, _) = self
                            .reconcile_reports_with_snapshot(&mut node_reports, &node_snapshot, ctx)
                            .await;
                        let prior_regressed = node_reports.iter().any(|r| r.outcome.is_failure())
                            || (args.wait_timeout.is_some() && any_draining);
                        if prior_regressed {
                            pre_wave_failed = true;
                            let remaining = total_targets.saturating_sub(wave_idx * max_parallel);
                            let msg = format!(
                                "stopped before wave {} because an earlier wave target regressed before dispatch; {remaining} remaining target node(s) were not started",
                                wave_idx + 1
                            );
                            warnings.push(msg.clone());
                            gate_failures.push(msg);
                            break;
                        }
                    }
                }
                waves += 1;
                let wave_results: Vec<(EvacuateNodeReport, Option<RepairedCordonState>)> =
                    futures_util::stream::iter(chunk.iter().copied())
                        .map(|node_id| {
                            self.execute_single_node_evacuate(
                                node_id,
                                &node_snapshot,
                                &initial_entries,
                                &ip_selected_nodes,
                                &args,
                            )
                        })
                        .buffered(args.max_parallel.get())
                        .collect()
                        .await;
                let mut wave_repaired_cordon = false;
                let mut wave_posted_drain = false;
                let mut wave_reports = Vec::with_capacity(wave_results.len());
                for (r, repair_state) in wave_results {
                    if matches!(
                        r.outcome,
                        EvacuateNodeOutcome::Drained
                            | EvacuateNodeOutcome::StartedDrain
                            | EvacuateNodeOutcome::EscalatedDrain
                    ) {
                        wave_posted_drain = true;
                    }
                    if r.outcome == EvacuateNodeOutcome::RepairedCordon {
                        wave_repaired_cordon = true;
                        any_wave_repaired_cordon = true;
                        if let Some(state) = repair_state {
                            repaired_cordons.insert(r.node_id, state);
                        }
                    }
                    wave_reports.push(r);
                }
                prior_wave_report_count = node_reports.len();
                node_reports.extend(wave_reports);
                if let Some(wait_timeout) = args.wait_timeout
                    && !args.dry_run
                    && let Err(err) = self
                        .wait_for_wave_drains(
                            &mut node_reports,
                            WaveWaitCtx {
                                force_recheck: waves > 1
                                    || wave_repaired_cordon
                                    || wave_posted_drain,
                                expectation: wait_expectation,
                                wait_timeout,
                                poll_interval: args.poll_interval,
                                containment,
                                policy: &mut policy,
                                warnings: &mut warnings,
                                repaired_cordons: &mut repaired_cordons,
                            },
                        )
                        .await
                {
                    let mut marked_any = false;
                    for node in node_reports.iter_mut().filter(|r| r.needs_drain_wait()) {
                        node.outcome = EvacuateNodeOutcome::Failed;
                        node.detail = Some(format!("drain wait verification failed: {err}"));
                        marked_any = true;
                    }
                    let msg = format!("wave {waves} drain wait failed: {err}");
                    warnings.push(msg.clone());
                    if !marked_any {
                        gate_failures.push(msg);
                    }
                }
                // Stop later waves on any failed live submission even without
                // `--wait-timeout`; only terminal-drain waiting requires it.
                let barrier_blocked = !args.dry_run
                    && (!gate_failures.is_empty()
                        || node_reports.iter().any(|r| {
                            r.outcome.is_failure()
                                || (args.wait_timeout.is_some()
                                    && r.drain_phase.as_deref()
                                        == Some(NodeDrainPhase::Draining.as_str()))
                        }));
                if barrier_blocked {
                    let remaining = total_targets.saturating_sub((wave_idx + 1) * max_parallel);
                    if remaining > 0 {
                        let msg = format!(
                            "stopped after wave {waves} because the wave did not finish cleanly; {remaining} remaining target node(s) were not started"
                        );
                        warnings.push(msg.clone());
                        gate_failures.push(msg);
                    }
                    break;
                }
            }
        }

        if !args.dry_run
            && !pre_wave_failed
            && (waves > 0 || lagging_scan_generation.is_some())
            && gate_failures.is_empty()
        {
            let post_res = async {
                if (waves > 1 || any_wave_repaired_cordon) && args.wait_timeout.is_none() {
                    let (snap, _, _) = self
                        .fetch_upgrade_node_timings()
                        .await
                        .map_err(|e| format!("post-wave node refresh failed ({e})"))?;
                    // Verify containment policy and cluster identity after fetching
                    // inventory and before any post-wave cordon repair POST.
                    self.refresh_live_containment_policy(
                        containment,
                        &mut policy,
                        &mut warnings,
                        "post-wave",
                    )
                    .await?;
                    let mut ctx =
                        ReconcileCtx::simple(wait_expectation, true, &mut repaired_cordons);
                    ctx.allow_unconfirmed_repair_lag = true;
                    ctx.containment = Some((containment, &mut policy, &mut warnings));
                    ctx.require_cordon_for_draining_prefix = prior_wave_report_count;
                    let (_, repaired_any) = self
                        .reconcile_reports_with_snapshot(&mut node_reports, &snap, ctx)
                        .await;
                    if repaired_any {
                        let (verify_snap, _, _) = self
                            .fetch_upgrade_node_timings()
                            .await
                            .map_err(|e| format!("post-repair node refresh failed ({e})"))?;
                        let mut vctx =
                            ReconcileCtx::simple(wait_expectation, false, &mut repaired_cordons);
                        vctx.allow_unconfirmed_repair_lag = true;
                        self.reconcile_reports_with_snapshot(&mut node_reports, &verify_snap, vctx)
                            .await;
                        self.refresh_live_containment_policy(
                            containment,
                            &mut policy,
                            &mut warnings,
                            "post-repair",
                        )
                        .await?;
                    }
                    Ok(())
                } else if waves == 0 && containment.lagging_selected.is_some() {
                    let (snap, resp_now, snap_inst) = self
                        .fetch_upgrade_node_timings()
                        .await
                        .map_err(|e| format!("post-scan node refresh failed ({e})"))?;
                    self.refresh_live_containment_policy(
                        containment,
                        &mut policy,
                        &mut warnings,
                        "post-scan",
                    )
                    .await?;
                    self.verify_lagging_selection_unchanged(
                        containment,
                        &policy,
                        NodeTimingsSample {
                            snapshot: &snap,
                            response_now: resp_now,
                            timings_instant: snap_inst,
                        },
                        &node_reports,
                        "post-scan",
                    )
                    .await
                } else {
                    self.refresh_live_containment_policy(
                        containment,
                        &mut policy,
                        &mut warnings,
                        "post-wave",
                    )
                    .await
                }
            }
            .await;
            if let Err(reason) = post_res {
                let prefix = if waves > 0 {
                    format!("after wave {waves}, ")
                } else {
                    String::new()
                };
                let msg = format!("{prefix}{reason}");
                warnings.push(msg.clone());
                gate_failures.push(msg);
            }
        }

        gate_failures.extend(
            node_reports
                .iter()
                .filter(|r| r.outcome.is_failure())
                .map(|r| {
                    let detail = r.detail.as_deref().unwrap_or("drain incomplete");
                    format!("node {} [{}] ({}): {detail}", r.name, r.node_id, r.outcome)
                }),
        );

        let report = EvacuateReport {
            evacuated: gate_failures.is_empty(),
            dry_run: args.dry_run,
            cluster_id: cluster.id,
            cluster_name: cluster.name,
            policy_generation: policy.generation,
            default_environment_ref: policy.default_environment_ref,
            selected_nodes: total_targets,
            waves,
            nodes: node_reports,
            warnings,
            gate_failures,
        };
        let count = report.gate_failures.len();
        let plural = if count == 1 { "" } else { "s" };
        finish_upgrade_gate(
            &report,
            report.evacuated,
            args.report_only,
            args.json,
            render_evacuate_report,
            || format!("runtime upgrade evacuate incomplete: {count} gate failure{plural}"),
        )
    }

    async fn execute_single_node_evacuate(
        &self,
        node_id: Uuid,
        snapshot: &NodeInventorySnapshot,
        initial_entries: &BTreeMap<Uuid, NodeInventoryEntry>,
        ip_selected_nodes: &BTreeSet<Uuid>,
        args: &RuntimeUpgradeEvacuateArgs,
    ) -> (EvacuateNodeReport, Option<RepairedCordonState>) {
        let Some(entry) = snapshot.entries.get(&node_id) else {
            return (missing_node_report(node_id, initial_entries), None);
        };
        if ip_selected_nodes.contains(&node_id)
            && let Some(initial) = initial_entries.get(&node_id)
            && (entry.address != initial.address || entry.instance_id != initial.instance_id)
        {
            return (
                EvacuateNodeReport::for_entry(
                    entry,
                    entry_drain_engine(entry),
                    EvacuateNodeOutcome::Failed,
                    entry.drain_phase.clone(),
                    Some(
                        "IP-selected node registration changed (address or instance_id differs from selection); refusing to drain replacement machine"
                            .to_string(),
                    ),
                ),
                None,
            );
        }
        let step = plan_node_drain(
            entry,
            args.engine.map(EvacuateDrainEngineArg::as_engine),
            args.gentle,
            args.hold,
            args.no_replace_after_terminate,
        );
        let existing_engine = entry_drain_engine(entry);
        let mk = |eng, outcome, phase, detail| {
            EvacuateNodeReport::for_entry(entry, eng, outcome, phase, detail)
        };

        match step {
            PlannedDrainStep::AlreadyComplete { outcome, phase } => {
                (mk(existing_engine, outcome, phase, None), None)
            }
            PlannedDrainStep::Ineligible { detail } => (
                mk(
                    existing_engine,
                    EvacuateNodeOutcome::Ineligible,
                    entry.drain_phase.clone(),
                    Some(detail),
                ),
                None,
            ),
            PlannedDrainStep::RepairCordon { phase, expectation } => {
                if args.dry_run {
                    return (
                        mk(
                            existing_engine,
                            EvacuateNodeOutcome::WouldRepairCordon,
                            phase,
                            Some("would POST :cordon to ensure Kubernetes cordon is set".into()),
                        ),
                        None,
                    );
                }
                match self.post_cordon_phase(node_id, phase, expectation).await {
                    Ok(repaired) => {
                        let eng = repaired.engine.or(existing_engine);
                        let repair_state = matches!(
                            repaired.phase,
                            NodeDrainPhase::Drained | NodeDrainPhase::Terminating
                        )
                        .then(|| {
                            RepairedCordonState::new(
                                repaired.phase.as_str().into(),
                                eng,
                                repaired.terminate_decrement_capacity,
                                repaired.identity,
                            )
                        });
                        (
                            mk(
                                eng,
                                EvacuateNodeOutcome::RepairedCordon,
                                Some(repaired.phase.as_str().into()),
                                None,
                            ),
                            repair_state,
                        )
                    }
                    Err((observed, detail)) => (
                        mk(
                            existing_engine,
                            EvacuateNodeOutcome::Failed,
                            observed,
                            Some(detail),
                        ),
                        None,
                    ),
                }
            }
            PlannedDrainStep::PostDrain {
                escalate,
                mut engine,
                request,
            } => {
                if args.dry_run {
                    let outcome = if escalate {
                        EvacuateNodeOutcome::WouldEscalateDrain
                    } else {
                        EvacuateNodeOutcome::WouldStartDrain
                    };
                    let detail = match engine {
                        NodeDrainEngine::V1 => format!("mode={}", request.mode),
                        NodeDrainEngine::V2 => {
                            format!("hold={}s", request.hold_seconds.unwrap_or(0))
                        }
                    };
                    return (
                        mk(
                            Some(engine),
                            outcome,
                            entry.drain_phase.clone(),
                            Some(detail),
                        ),
                        None,
                    );
                }
                let url = action_url(&self.base_url, &node_id.to_string(), "drain");
                let mut applied_mode = request.mode;
                let mut result = self
                    .send_with_timeout(self.http.post(&url).json(&request), DRAIN_REQUEST_TIMEOUT)
                    .await;
                if let Err(ref err) = result
                    && engine == NodeDrainEngine::V1
                    && !escalate
                    && args.engine.is_none()
                    && !args.gentle
                    && entry.role == NodeRole::Worker
                    && is_v1_refused_while_v2_enabled(err)
                {
                    engine = NodeDrainEngine::V2;
                    applied_mode = NodeDrainMode::Gentle;
                    let v2_request = DrainRequest {
                        replace_after_terminate: request.replace_after_terminate,
                        mode: applied_mode,
                        require_undrained: request.require_undrained,
                        engine: Some(NodeDrainEngine::V2),
                        hold_seconds: Some(0),
                    };
                    result = self
                        .send_with_timeout(
                            self.http.post(&url).json(&v2_request),
                            DRAIN_REQUEST_TIMEOUT,
                        )
                        .await;
                }
                let report = match result {
                    Ok(body) => {
                        match parse_post_drain_phase(
                            &body,
                            node_id,
                            engine,
                            applied_mode,
                            args.no_replace_after_terminate,
                        ) {
                            Ok(phase) => {
                                let outcome = match phase {
                                    NodeDrainPhase::Drained | NodeDrainPhase::Terminating => {
                                        EvacuateNodeOutcome::Drained
                                    }
                                    NodeDrainPhase::Draining if escalate => {
                                        EvacuateNodeOutcome::EscalatedDrain
                                    }
                                    NodeDrainPhase::Draining => EvacuateNodeOutcome::StartedDrain,
                                };
                                EvacuateNodeReport::for_entry(
                                    entry,
                                    Some(engine),
                                    outcome,
                                    Some(phase.as_str().to_string()),
                                    None,
                                )
                            }
                            Err((phase, detail)) => EvacuateNodeReport::for_entry(
                                entry,
                                Some(engine),
                                EvacuateNodeOutcome::Failed,
                                phase,
                                Some(detail),
                            ),
                        }
                    }
                    Err(drain_err) => {
                        let mut cordon_fail_note = None;
                        if args.cordon_fallback
                            && matches!(drain_err, CliError::Api { status: 409, .. })
                            && supports_cordon_or_drain(entry)
                        {
                            let cordon_url =
                                action_url(&self.base_url, &node_id.to_string(), "cordon");
                            match self.send(self.http.post(cordon_url)).await {
                                Ok(_) => {
                                    return (
                                        EvacuateNodeReport::for_entry(
                                            entry,
                                            Some(engine),
                                            EvacuateNodeOutcome::CordonedFallback,
                                            entry.drain_phase.clone(),
                                            Some(format!(
                                                "drain failed ({drain_err}); cordoned Kubernetes node (new pods blocked, resident VMs NOT evacuated)"
                                            )),
                                        ),
                                        None,
                                    );
                                }
                                Err(cordon_err) => {
                                    cordon_fail_note = Some(cordon_err);
                                }
                            }
                        }
                        let committed_503_phase = match &drain_err {
                            CliError::Api { status: 503, body } => {
                                parse_committed_503_drain_phase(body)
                            }
                            _ => None,
                        };
                        let (reported_phase, detail) = match (drain_err, cordon_fail_note) {
                            (CliError::Transport(err), _) => (
                                entry.drain_phase.clone(),
                                format!(
                                    "drain request outcome unknown ({err}); inspect `space-admin-cli get-node {}` before retrying",
                                    entry.id
                                ),
                            ),
                            (other, Some(cordon_err)) => (
                                entry.drain_phase.clone(),
                                format!(
                                    "drain failed ({other}); cordon fallback failed ({cordon_err})"
                                ),
                            ),
                            (other, None) => match committed_503_phase {
                                Some(phase) => (
                                    Some(phase),
                                    format!(
                                        "drain committed in DB but Kubernetes cordon is incomplete ({other}); inspect `space-admin-cli get-node {}`",
                                        entry.id
                                    ),
                                ),
                                None => (entry.drain_phase.clone(), other.to_string()),
                            },
                        };
                        EvacuateNodeReport::for_entry(
                            entry,
                            Some(engine),
                            EvacuateNodeOutcome::Failed,
                            reported_phase,
                            Some(detail),
                        )
                    }
                };
                (report, None)
            }
        }
    }

    async fn refresh_live_containment_policy(
        &self,
        spec: EvacuateContainmentSpec<'_>,
        policy: &mut UpgradePolicy,
        warnings: &mut Vec<String>,
        phase: &'static str,
    ) -> Result<(), String> {
        let refreshed = self
            .fetch_upgrade_policy()
            .await
            .map_err(|e| format!("{phase} policy refresh failed ({e})"))?;
        self.verify_cluster_unchanged(spec.cluster, "evacuate containment policy check")
            .await
            .map_err(|e| format!("cluster verification failed ({e})"))?;
        *policy = refreshed;
        let mut unused_gates = Vec::new();
        validate_evacuate_policy_guards(
            spec.environments,
            spec.target,
            policy,
            false,
            warnings,
            &mut unused_gates,
        )
        .map_err(|e| format!("containment policy changed ({e})"))?;
        if let Some(scan_gen) = spec.lagging_scan_generation
            && policy.generation != scan_gen
        {
            return Err(format!(
                "policy generation changed from {scan_gen} to {} since --lagging-nodes scan; re-run runtime upgrade evacuate",
                policy.generation
            ));
        }
        Ok(())
    }

    async fn verify_lagging_selection_unchanged(
        &self,
        spec: EvacuateContainmentSpec<'_>,
        policy: &UpgradePolicy,
        timings: NodeTimingsSample<'_>,
        dispatched: &[EvacuateNodeReport],
        phase: &'static str,
    ) -> Result<(), String> {
        let Some(expected) = spec.lagging_selected else {
            return Ok(());
        };
        let node_pages = self
            .fetch_upgrade_node_pages()
            .await
            .map_err(|e| format!("{phase} lagging-node recheck failed ({e})"))?;
        let eval_now = advance_eval_now(timings.response_now, timings.timings_instant.elapsed());
        let block_nodes = evaluate_block_nodes(
            spec.environments,
            &[],
            policy.generation,
            false,
            policy,
            &node_pages,
            timings.snapshot,
            eval_now,
        );
        let mut scan_failures = Vec::new();
        collect_node_scan_consistency_failures(
            &block_nodes,
            "runtime upgrade evacuate",
            &mut scan_failures,
        );
        if let Some(first) = scan_failures.first() {
            return Err(format!("{phase} lagging-node recheck failed ({first})"));
        }
        let dispatched_ids: BTreeSet<Uuid> = dispatched.iter().map(|r| r.node_id).collect();
        let remaining_expected: BTreeSet<Uuid> =
            expected.difference(&dispatched_ids).copied().collect();
        let remaining_current: BTreeSet<Uuid> = block_nodes
            .lagging_nodes
            .iter()
            .filter(|n| n.role == NodeRole::Worker && !dispatched_ids.contains(&n.node_id))
            .map(|n| n.node_id)
            .collect();
        if remaining_current != remaining_expected {
            return Err(
                "lagging-worker selection changed since initial --lagging-nodes scan; re-run runtime upgrade evacuate"
                    .to_string(),
            );
        }
        Ok(())
    }

    async fn refresh_live_wave_state(
        &self,
        spec: EvacuateContainmentSpec<'_>,
        policy: &mut UpgradePolicy,
        node_snapshot: &mut NodeInventorySnapshot,
        dispatched: &[EvacuateNodeReport],
        warnings: &mut Vec<String>,
    ) -> Result<(), String> {
        let (snap, response_now, timings_instant) = self
            .fetch_upgrade_node_timings()
            .await
            .map_err(|e| format!("pre-wave node refresh failed ({e})"))?;
        *node_snapshot = snap;
        self.refresh_live_containment_policy(spec, policy, warnings, "pre-wave")
            .await?;
        self.verify_lagging_selection_unchanged(
            spec,
            policy,
            NodeTimingsSample {
                snapshot: node_snapshot,
                response_now,
                timings_instant,
            },
            dispatched,
            "pre-wave",
        )
        .await
    }
}

fn parse_committed_503_drain_phase(body: &str) -> Option<String> {
    let parsed: serde_json::Value = serde_json::from_str(body).ok()?;
    parsed
        .get("db_state")?
        .get("drain_phase")?
        .as_str()
        .map(str::to_string)
}

pub(super) fn parse_post_drain_phase(
    body: &str,
    node_id: Uuid,
    expected_engine: NodeDrainEngine,
    expected_mode: NodeDrainMode,
    no_replace_after_terminate: bool,
) -> Result<NodeDrainPhase, (Option<String>, String)> {
    let (phase, resp) = parse_post_action_phase(body, ":drain")?;
    if no_replace_after_terminate && !resp.terminate_decrement_capacity {
        return Err((
            Some(phase.as_str().to_string()),
            format!(
                "`:drain` returned a replacing drain (`replace_after_terminate=true`), conflicting with `--no-replace-after-terminate`; inspect `space-admin-cli get-node {node_id}`"
            ),
        ));
    }
    let actual_engine = plan::require_active_engine(
        resp.drain_engine.as_deref(),
        resp.drain_phase.as_deref(),
        resp.drain_mode.map(|m| m.as_str()),
        "`:drain`",
    )
    .map_err(|msg| (Some(phase.as_str().to_string()), msg))?;
    if actual_engine != expected_engine {
        return Err((
            Some(phase.as_str().to_string()),
            format!(
                "`:drain` returned drain engine `{}` instead of `{}`; inspect `space-admin-cli get-node {node_id}`",
                drain_engine_label(Some(actual_engine)),
                drain_engine_label(Some(expected_engine)),
            ),
        ));
    }
    if phase == NodeDrainPhase::Draining && expected_engine == NodeDrainEngine::V1 {
        let actual_mode = resp.drain_mode.unwrap_or_default();
        if actual_mode != expected_mode {
            return Err((
                Some(phase.as_str().to_string()),
                format!(
                    "`:drain` returned unconfirmed in-flight state (engine=v1, mode={actual_mode}; expected engine=v1, mode={expected_mode}); inspect `space-admin-cli get-node {node_id}`",
                ),
            ));
        }
    }
    Ok(phase)
}

fn missing_node_report(
    node_id: Uuid,
    initial_entries: &BTreeMap<Uuid, NodeInventoryEntry>,
) -> EvacuateNodeReport {
    if let Some(initial) = initial_entries.get(&node_id) {
        let (outcome, phase, msg) = if is_drainable_worker(initial) {
            (
                EvacuateNodeOutcome::Drained,
                Some("absent".to_string()),
                "worker absent from `/admin/api/v1/nodes` inventory before wave started",
            )
        } else {
            (
                EvacuateNodeOutcome::Ineligible,
                initial.drain_phase.clone(),
                "non-drainable node absent from `/admin/api/v1/nodes` inventory",
            )
        };
        return EvacuateNodeReport::for_entry(
            initial,
            entry_drain_engine(initial),
            outcome,
            phase,
            Some(msg.to_string()),
        );
    }
    EvacuateNodeReport {
        node_id,
        name: "-".to_string(),
        role: NodeRole::Worker,
        engine: None,
        outcome: EvacuateNodeOutcome::Ineligible,
        drain_phase: None,
        detail: Some("node absent from `/admin/api/v1/nodes` inventory".to_string()),
    }
}

fn validate_evacuate_policy_guards(
    environments: &[EnvironmentReference],
    target: Option<EnvironmentReference>,
    policy: &UpgradePolicy,
    dry_run: bool,
    warnings: &mut Vec<String>,
    gate_failures: &mut Vec<String>,
) -> Result<(), CliError> {
    let mut require_or_gate = |ok: bool, msg: String| -> Result<(), CliError> {
        if ok {
            Ok(())
        } else if dry_run {
            warnings.push(msg.clone());
            gate_failures.push(msg);
            Ok(())
        } else {
            Err(CliError::Argument(msg))
        }
    };

    require_or_gate(
        policy.default_environment_ref.is_some(),
        "cluster default_environment_ref is unset; set a safe default before evacuating nodes so restored sandboxes don't fall back to per-node defaults".to_string(),
    )?;
    if let Err(msg) = validate_active_target_default(target, policy, "evacuation") {
        require_or_gate(false, msg)?;
    }
    for &env in environments {
        let is_blocked = policy
            .entry(env)
            .is_some_and(|e| e.state == PolicyEnvironmentState::Blocked);
        require_or_gate(
            is_blocked,
            format!(
                "environment {env} isn't `blocked` in cluster policy; run `space-admin-cli runtime upgrade block --environment {env} --reason <REASON>` before live evacuation"
            ),
        )?;
    }
    Ok(())
}
