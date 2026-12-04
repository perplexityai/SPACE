//! Sandbox desired-state deletion reports, which internal-api records.

use pplx_space_metrics_emit::{counter, distribution, tag};

/// Per desired-state request: how many requested sandbox ids had no
/// cluster row. A distribution so both the fleet-wide backlog drain and
/// per-node outliers stay observable while cluster-deleted eviction runs.
pub fn sandbox_desired_state_deleted_reported(node: &str, count: u64) {
    distribution(
        "reconcile.sandbox_desired_state.deleted_reported",
        count as f64,
        &[tag("node", node)],
    );
}

/// The deleted partition exceeded the plausibility threshold and was
/// suppressed instead of returned. Any occurrence warrants immediate
/// investigation of cluster database staleness or misrouting.
pub fn sandbox_desired_state_deleted_suppressed() {
    counter("reconcile.sandbox_desired_state.deleted_suppressed", 1, &[]);
}

/// Closed-vocabulary reason tag for `irrelevant_sandboxes` reported on
/// `GetNodeSandboxDesiredState`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IrrelevantSandboxMetricReason {
    NotPlacedHereNeverRan,
    ExecutionSuperseded,
}

impl IrrelevantSandboxMetricReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NotPlacedHereNeverRan => "not_placed_here_never_ran",
            Self::ExecutionSuperseded => "execution_superseded",
        }
    }
}

/// Count of sandboxes reported as irrelevant on `GetNodeSandboxDesiredState`,
/// tagged by closed-vocabulary proof reason.
pub fn sandbox_desired_state_irrelevant_reported(
    reason: IrrelevantSandboxMetricReason,
    count: u64,
) {
    if count == 0 {
        return;
    }
    counter(
        "reconcile.sandbox_desired_state.irrelevant_reported",
        count,
        &[tag("reason", reason.as_str())],
    );
}

/// The `irrelevant_sandboxes` list exceeded the plausibility threshold and was
/// suppressed instead of returned.
pub fn sandbox_desired_state_irrelevant_suppressed() {
    counter(
        "reconcile.sandbox_desired_state.irrelevant_suppressed",
        1,
        &[],
    );
}
