//! The ingress preparation and session-route started-recovery metrics the
//! API server records.

use pplx_space_metrics_emit::{counter, distribution, metric_vocabulary, tag};

/// Access preparation separates observing an existing restore owner from
/// entering the existing activation path. No per-sandbox metric labels.
pub fn ingress_preparation_path(observing: bool) {
    counter(
        "internal_api.ingress.preparation_path",
        1,
        &[tag(
            "path",
            if observing {
                "observe_owner"
            } else {
                "access_activation"
            },
        )],
    );
}

metric_vocabulary!(
    /// What the lifecycle owner did with a session route's request to
    /// recover a `started` sandbox with no node, behind
    /// `SPACE_SESSION_ROUTE_STARTED_RECOVERY_ENABLED`. Requests for a row
    /// that is not `started` without a node take the implicit-wake path as
    /// before and record nothing here.
    StartedRecoveryDecision {
        /// A recovery task started for the sandbox.
        Accepted => "accepted",
        /// One this process started for the sandbox is still running.
        Joined => "joined",
        /// Declined; `reason` says why.
        Declined => "declined",
    }
);

metric_vocabulary!(
    /// Why the lifecycle owner declined a session route's started recovery.
    StartedRecoveryDeclineReason {
        /// Not declined.
        None => "none",
        /// Its placement changed under a minute ago: the teardown or
        /// placement that moved it may still be writing.
        Settling => "settling",
        /// A start, resume, restore or wake is queued or running for it, or
        /// its execution holds a live activation attempt; that owner places
        /// it.
        ActivationPending => "activation_pending",
        /// This process runs as many session-route recoveries as it allows.
        Capacity => "capacity",
        /// The API is shutting down.
        ShuttingDown => "shutting_down",
        /// This substrate cannot recover a `started` sandbox that has no active
        /// node (for example Direct, whose wake requires an assigned worker).
        UnsupportedSubstrate => "unsupported_substrate",
    }
);

pub fn started_recovery_decision(
    decision: StartedRecoveryDecision,
    reason: StartedRecoveryDeclineReason,
) {
    counter(
        "internal_api.ingress.started_recovery.decision",
        1,
        &[tag("decision", decision), tag("reason", reason)],
    );
}

metric_vocabulary!(
    /// How a session-route started recovery the owner accepted ended.
    StartedRecoveryResult {
        /// The sandbox is `started` on a node.
        Recovered => "recovered",
        /// The wake path finished, but the sandbox is not `started` on a
        /// node: a suspend superseded it, or its wake policy refused the
        /// activity once the lifecycle had moved.
        NotRecovered => "not_recovered",
        /// By the time the task ran, the row was no longer eligible.
        NoLongerEligible => "no_longer_eligible",
        /// The wake path failed or ran out of time.
        Failed => "failed",
    }
);

/// One accepted session-route started recovery ended: its result, and how
/// long the task ran.
pub fn started_recovery_result(result: StartedRecoveryResult, elapsed: std::time::Duration) {
    counter(
        "internal_api.ingress.started_recovery.result",
        1,
        &[tag("result", result)],
    );
    distribution(
        "internal_api.ingress.started_recovery.duration_ms",
        elapsed.as_secs_f64() * 1000.0,
        &[tag("result", result)],
    );
}
