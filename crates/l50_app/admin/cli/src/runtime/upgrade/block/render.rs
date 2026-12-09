use pplx_space_execution_spec::EnvironmentReference;
use serde::Serialize;
use uuid::Uuid;

use super::{
    BlockEnvironmentOutcome, BlockNodesSummary, PolicyEnvironmentState, PopulationSummary,
    UpgradePopulation, append_titled_list, describe_legacy, new_condensed_table, opt_env,
};

#[derive(Clone, Debug, Serialize)]
pub(super) struct UnattributedPopulationSummary {
    pub(super) unbound: PopulationSummary,
    pub(super) unrecorded: PopulationSummary,
    pub(super) invalid: PopulationSummary,
}

impl UnattributedPopulationSummary {
    pub(super) fn from_population(pop: &UpgradePopulation) -> Self {
        Self {
            unbound: PopulationSummary::from(&pop.unbound),
            unrecorded: PopulationSummary::from(&pop.unrecorded),
            invalid: PopulationSummary::from(&pop.invalid),
        }
    }
    pub(super) fn runnable_sandboxes(&self) -> u64 {
        self.unbound.runnable_sandboxes
            + self.unrecorded.runnable_sandboxes
            + self.invalid.runnable_sandboxes
    }
    pub(super) fn in_use_releases(&self) -> u64 {
        self.unbound.template_releases_in_use + self.invalid.template_releases_in_use
    }
    pub(super) fn gates(&self) -> bool {
        self.runnable_sandboxes() > 0 || self.in_use_releases() > 0
    }
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct BlockEnvironmentPlan {
    pub(super) environment_ref: EnvironmentReference,
    pub(super) previous_state: Option<PolicyEnvironmentState>,
    pub(super) outcome: BlockEnvironmentOutcome,
    pub(super) requires_strand: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) applied_generation: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) error: Option<String>,
    pub(super) bound: PopulationSummary,
    pub(super) unfinished_template_campaigns: Vec<Uuid>,
}

#[derive(Debug, Serialize)]
pub(super) struct BlockStateCaptureSummary {
    pub(super) state_file: String,
    pub(super) captured_baseline: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) bound_target: Option<bool>,
}

#[derive(Debug, Serialize)]
pub(super) struct BlockReport {
    pub(super) contained: bool,
    pub(super) dry_run: bool,
    pub(super) cluster_id: Uuid,
    pub(super) cluster_name: String,
    pub(super) policy_generation: Option<u64>,
    pub(super) live_policy_available: bool,
    pub(super) default_environment_ref: Option<EnvironmentReference>,
    pub(super) legacy_unbound_allowed: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) state_capture: Option<BlockStateCaptureSummary>,
    pub(super) reconcile_nudged: bool,
    pub(super) polls: usize,
    pub(super) environments: Vec<BlockEnvironmentPlan>,
    pub(super) unattributed: UnattributedPopulationSummary,
    pub(super) nodes: BlockNodesSummary,
    pub(super) fence_gaps: Vec<String>,
    pub(super) warnings: Vec<String>,
    pub(super) gate_failures: Vec<String>,
}

pub(super) fn render_block_report(report: &BlockReport) -> String {
    let heading = match (report.dry_run, report.contained) {
        (true, true) => "Runtime upgrade 0-day block (dry run): READY",
        (true, false) => "Runtime upgrade 0-day block (dry run): BLOCKED BY GATES",
        (false, true) => "Runtime upgrade 0-day block: CONTAINED",
        (false, false) => "Runtime upgrade 0-day block: INCOMPLETE",
    };
    let policy_line = match report.policy_generation {
        Some(g) => format!(
            "Policy generation: {g} (default: {}, legacy unbound: {})",
            opt_env(report.default_environment_ref),
            describe_legacy(report.legacy_unbound_allowed),
        ),
        None => format!(
            "Policy: unavailable (post-block scan failed; expected generation: {})",
            report.nodes.expected_generation,
        ),
    };
    let n = &report.nodes;
    let nudged = if report.reconcile_nudged {
        ", reconcile nudged"
    } else {
        ""
    };
    let mut out = format!(
        "{heading}\nCluster: {} ({})\n{policy_line}\n",
        report.cluster_name, report.cluster_id
    );
    if let Some(sc) = &report.state_capture {
        let action = match (report.dry_run, sc.captured_baseline) {
            (true, true) => "would capture baseline policy",
            (true, false) => "existing baseline policy preserved",
            (false, true) => "captured baseline policy",
            (false, false) => "kept existing baseline policy",
        };
        out.push_str(&format!("Rollback state: {} ({action})\n", sc.state_file));
    }
    out.push_str(&format!(
        "Runtime nodes: {}/{} converged ({} worker, {} builder; {} cluster control-plane ignored; {} poll(s){nudged})\n",
        n.converged_runtime_nodes, n.worker_nodes + n.builder_nodes, n.worker_nodes,
        n.builder_nodes, n.cluster_nodes, report.polls,
    ));
    let mut table = new_condensed_table(&[
        "ENVIRONMENT",
        "PREVIOUS",
        "OUTCOME",
        "BOUND RUNNABLE SBX",
        "BOUND IN-USE RELEASES",
        "TEMPLATE CAMPAIGNS",
    ]);
    for env in &report.environments {
        let prev = env
            .previous_state
            .map_or_else(|| "unset".into(), |s| s.to_string());
        table.add_row(vec![
            env.environment_ref.to_string(),
            prev,
            env.outcome.as_str().into(),
            env.bound.runnable_sandboxes.to_string(),
            env.bound.template_releases_in_use.to_string(),
            env.unfinished_template_campaigns.len().to_string(),
        ]);
    }
    out.push_str(&table.to_string());
    if !n.lagging_nodes.is_empty() {
        let mut t =
            new_condensed_table(&["LAGGING NODE", "NAME", "ROLE", "FENCE STATUS", "DETAIL"]);
        for node in &n.lagging_nodes {
            t.add_row(vec![
                node.node_id.to_string(),
                node.name.clone(),
                node.role.to_string(),
                node.fence_status.as_str().into(),
                node.detail_with_cordon_error(),
            ]);
        }
        out.push_str(&format!("\n{t}"));
    }
    append_titled_list(&mut out, "Fence gaps", &report.fence_gaps);
    append_titled_list(&mut out, "Warnings", &report.warnings);
    append_titled_list(&mut out, "Gate failures", &report.gate_failures);
    out
}
