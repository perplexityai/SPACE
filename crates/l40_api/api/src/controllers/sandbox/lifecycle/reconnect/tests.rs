use super::*;
use crate::controllers::ControllerRetryAfterCause;
use crate::controllers::substrate::ActivationRejectionKind;

type ReconnectTagTuple = (
    &'static str,
    &'static str,
    &'static str,
    &'static str,
    &'static str,
);

fn tuple_from_tags(tags: ReconnectAttemptTags) -> ReconnectTagTuple {
    (
        tags.outcome.as_str(),
        tags.terminal_phase.as_str(),
        tags.reason.as_str(),
        tags.entrypoint.as_str(),
        tags.initial_lifecycle,
    )
}

fn tags_for_outcome(
    identity: SandboxApiMetricIdentity,
    initial_lifecycle: &str,
    outcome: ReconnectOutcome,
    terminal_phase: ReconnectTerminalPhase,
    reason: ReconnectReason,
) -> ReconnectTagTuple {
    tuple_from_tags(
        reconnect_attempt_tags(identity, initial_lifecycle, outcome, terminal_phase, reason)
            .expect("identity should be a reconnect entrypoint"),
    )
}

fn tags_for_controller_error(
    identity: SandboxApiMetricIdentity,
    initial_lifecycle: &str,
    err: ControllerError,
) -> ReconnectTagTuple {
    let (outcome, terminal_phase, reason) = reconnect_admission_refusal_outcome(&err);
    tags_for_outcome(identity, initial_lifecycle, outcome, terminal_phase, reason)
}

#[test]
fn reconnect_tags_classify_rejections_and_post_wake_cas_loss() {
    for (outcome, terminal_phase, reason, initial_lifecycle, expected) in [
        (
            ReconnectOutcome::Rejected,
            ReconnectTerminalPhase::Api,
            ReconnectReason::DrainBlocked,
            "paused",
            ("rejected", "api", "drain_blocked", "connect", "paused"),
        ),
        (
            ReconnectOutcome::Rejected,
            ReconnectTerminalPhase::Api,
            ReconnectReason::TerminalLifecycle,
            "failed",
            ("rejected", "api", "terminal_lifecycle", "connect", "failed"),
        ),
        (
            ReconnectOutcome::WakeFailed,
            ReconnectTerminalPhase::Api,
            ReconnectReason::PostWakeCasLost,
            "suspended",
            (
                "wake_failed",
                "api",
                "post_wake_cas_lost",
                "connect",
                "suspended",
            ),
        ),
    ] {
        let tags = tags_for_outcome(
            SandboxApiMetricIdentity::ecw("connect"),
            initial_lifecycle,
            outcome,
            terminal_phase,
            reason,
        );

        assert_eq!(tags, expected);
    }
}

#[test]
fn reconnect_tags_classify_client_limiter_rejection() {
    // The ECW connect handler records this when the per-client concurrency
    // limiter rejects a reconnect in enforce mode — before the sandbox is
    // fetched, so the lifecycle it passes is empty and tags as `unknown`.
    // Keeping this on the reconnect series is what stops the retry-storm
    // alert from going blind to limiter-rejected retries.
    let tags = tags_for_outcome(
        SandboxApiMetricIdentity::ecw("connect"),
        "",
        ReconnectOutcome::Rejected,
        ReconnectTerminalPhase::Api,
        ReconnectReason::RateLimited,
    );

    assert_eq!(
        tags,
        ("rejected", "api", "rate_limited", "connect", "unknown")
    );
}

#[test]
fn reconnect_tags_classify_cluster_admission_rejection() {
    // The cluster activation limiter rejects a wake/restore with a 429.
    // The Wake admission gate records this on the reconnect series instead
    // of 429ing silently, so a control-plane-throttled retry storm stays
    // visible to the monitor.
    // These build the two *actual* admission error shapes (see
    // `ActivationRejectionKind::controller_error`): the rate-limited case carries a
    // `ClusterActivationAdmission` cause; the empty-cluster case is a bare
    // 429 with only a Retry-After header (no cause). Both must classify as
    // admission exhaustion, never `wake_failed`/`substrate`.
    let retry_after = std::time::Duration::from_secs(1);
    let rate_limited = || {
        ControllerError::rate_limited("cluster activation rate limited")
            .with_retry_after_header(retry_after)
            .with_retry_after_cause(ControllerRetryAfterCause::ClusterActivationAdmission)
    };
    let empty_cluster = || {
        ControllerError::rate_limited("cluster has no capacity")
            .with_retry_after_header(retry_after)
    };

    for build in [
        &rate_limited as &dyn Fn() -> ControllerError,
        &empty_cluster as &dyn Fn() -> ControllerError,
    ] {
        assert_eq!(
            tags_for_controller_error(
                SandboxApiMetricIdentity::ecw("connect"),
                "suspended",
                build(),
            ),
            ("exhausted", "api", "wait_budget", "connect", "suspended")
        );
    }
}

#[test]
fn reconnect_tags_classify_deferred_restore_admission_rejection() {
    // Waking a suspended/restoring sandbox defers the cluster-activation
    // charge to the substrate RecoveryCharge path, which surfaces a 429 as
    // `SubstrateError::AdmissionRejected`. It must classify the same as a
    // direct-wake admission 429 (exhausted/wait_budget), not the generic
    // `rejected/unavailable`, so restore-path and direct-wake admission
    // rejections don't split across two outcome/reason series.
    // The substrate's charges never run the cold-create capacity gates, so
    // `NoFreeSlot` and `UnscheduledPodBacklog` can't arrive this way.
    for kind in [
        ActivationRejectionKind::RateLimited,
        ActivationRejectionKind::EmptyCluster,
    ] {
        let err = SubstrateError::AdmissionRejected {
            message: "cluster activation admission rejected".to_string(),
            retry_after: Some(std::time::Duration::from_secs(1)),
            kind,
            live_cap: false,
        };
        let (outcome, terminal_phase, reason) = reconnect_error_outcome("suspended", &err);
        assert_eq!(
            (outcome.as_str(), terminal_phase.as_str(), reason.as_str()),
            ("exhausted", "api", "wait_budget")
        );
    }
}

/// An attempt that lost a database lock race must not be counted as a wake
/// failure, and must stay distinguishable from budget exhaustion.
///
/// Two separate properties, and each one is what a different consumer needs.
/// `outcome` is what the reconnect health alerting reads: a lost race wrote
/// nothing and the identical request succeeds on retry, so counting it as
/// `wake_failed` would put Postgres contention into the series that says the
/// sandbox path is broken. `reason` is what the per-environment `lock_timeout`
/// rollout reads: folding it into `wait_budget` — where the sibling
/// control-plane-saturation case already sits — would hide "the bound is
/// firing" behind restore-budget exhaustion, which is the one signal the
/// rollout has to watch.
#[test]
fn reconnect_tags_classify_a_lost_database_lock_race() {
    let contended = SubstrateError::LockContention {
        message: "failed to lock sandbox for execution materialization: 55P03".to_string(),
    };
    let (outcome, terminal_phase, reason) = reconnect_error_outcome("suspended", &contended);
    assert_eq!(
        (outcome.as_str(), terminal_phase.as_str(), reason.as_str()),
        ("exhausted", "restore", "lock_contention")
    );

    // Not the wake-fault series a `Failed` takes...
    let failed = SubstrateError::Failed {
        message: "failed to parse sandbox execution lifecycle".to_string(),
    };
    let (failed_outcome, _, failed_reason) = reconnect_error_outcome("suspended", &failed);
    assert_eq!(failed_outcome.as_str(), "wake_failed");
    assert_ne!(reason.as_str(), failed_reason.as_str());

    // ...and not the same reason as the budget/admission cases it shares
    // `exhausted` with.
    let admission = SubstrateError::AdmissionRejected {
        message: "cluster activation admission rejected".to_string(),
        retry_after: Some(std::time::Duration::from_secs(1)),
        kind: ActivationRejectionKind::RateLimited,
        live_cap: false,
    };
    let (admission_outcome, _, admission_reason) = reconnect_error_outcome("suspended", &admission);
    assert_eq!(admission_outcome.as_str(), outcome.as_str());
    assert_ne!(reason.as_str(), admission_reason.as_str());
}

#[test]
fn a_live_cap_refusal_is_its_own_error_kind_apart_from_cluster_admission() {
    // A refusal at the client's live cap carries its own kind, so the
    // reconnect classifier and request metrics never read it as a cluster
    // admission refusal, which a bare 429 with a Retry-After would be.
    let refused = ControllerError::live_cap_refused(
        "client at its live sandbox cap",
        Some(std::time::Duration::from_secs(5)),
    );
    assert!(refused.is_live_cap_refusal());
    assert!(!refused.is_cluster_admission_rejection());
    let saturated = crate::controllers::substrate::ActivationRejectionKind::EmptyCluster
        .controller_error(
            "no eligible node".into(),
            Some(std::time::Duration::from_secs(5)),
        );
    assert!(saturated.is_cluster_admission_rejection());
    assert!(!saturated.is_live_cap_refusal());
}

#[test]
fn a_substrate_live_cap_refusal_converts_to_the_live_cap_error_kind() {
    // The pod-create check's refusal reaches the controller as a substrate
    // error and converts to the same kind as the entry check's.
    let refused = SubstrateError::AdmissionRejected {
        message: "client at its live sandbox cap".to_string(),
        retry_after: Some(std::time::Duration::from_secs(5)),
        kind: crate::controllers::substrate::ActivationRejectionKind::LiveCap,
        live_cap: true,
    };
    let converted = ControllerError::from(refused);
    assert!(converted.is_live_cap_refusal());
    assert!(!converted.is_cluster_admission_rejection());
    assert_eq!(converted.retry_after_cause(), None);
}

mod activation_timeout_tests {
    use super::*;
    use crate::models::SandboxActivationRequest;

    #[test]
    fn caller_ready_timeout_is_clamped_to_alb_budget() {
        // A caller-supplied wait above the budget must be capped, or the
        // restore/wake/start handler could run past the gateway ceiling.
        let request = SandboxActivationRequest {
            blocking: Some(true),
            ready_timeout_secs: Some(600),
        };
        let options = resolve_activation_options(Some(&request), true).unwrap();
        assert_eq!(options.ready_timeout, DEFAULT_BLOCKING_WAIT_TIMEOUT);
    }

    #[test]
    fn caller_ready_timeout_below_budget_is_preserved() {
        let request = SandboxActivationRequest {
            blocking: Some(true),
            ready_timeout_secs: Some(30),
        };
        let options = resolve_activation_options(Some(&request), true).unwrap();
        assert_eq!(options.ready_timeout, Duration::from_secs(30));
    }

    #[test]
    fn missing_ready_timeout_defaults_to_alb_budget() {
        let options = resolve_activation_options(None, true).unwrap();
        assert_eq!(
            DEFAULT_BLOCKING_WAIT_TIMEOUT,
            crate::controllers::substrate::NODE_RPC_BLOCKING_BUDGET
        );
        assert_eq!(options.ready_timeout, DEFAULT_BLOCKING_WAIT_TIMEOUT);
    }

    #[test]
    fn zero_ready_timeout_is_rejected() {
        let request = SandboxActivationRequest {
            blocking: Some(true),
            ready_timeout_secs: Some(0),
        };
        resolve_activation_options(Some(&request), true).unwrap_err();
    }
}
