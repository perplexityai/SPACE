use super::*;

#[test]
fn pooled_prepare_failure_falls_back_only_for_fallthrough_create() {
    assert_eq!(
        pooled_prepare_failure_disposition(CreateBootMode::Fallthrough),
        PooledPrepareFailureDisposition::FallbackToOnDemand
    );
    assert_eq!(
        pooled_prepare_failure_disposition(CreateBootMode::Pool),
        PooledPrepareFailureDisposition::Propagate
    );
}

#[test]
fn pooled_prepare_transport_failure_reclaims_before_cold_fallback() {
    for message in [
        "pooled sandbox metadata update failed: status: Unknown, message: \"transport error\"",
        "pooled sandbox metadata update failed: status: Unavailable, message: \"http2 error\"",
        "pooled sandbox metadata update failed: status: Unavailable, message: \"connection reset\"",
        "pooled sandbox metadata update failed: status: DeadlineExceeded, message: \"worker-node-api/update_sandbox deadline exceeded while running RPC\"",
    ] {
        let error = ControllerError::service_unavailable(message);
        assert_eq!(
            pooled_prepare_failure_action(CreateBootMode::Fallthrough, &error, 1),
            PooledPrepareFailureAction::ReclaimPool,
            "{message}"
        );
        assert_eq!(
            pooled_prepare_failure_action(
                CreateBootMode::Fallthrough,
                &error,
                MAX_POOLED_PREPARE_RECLAIM_ATTEMPTS
            ),
            PooledPrepareFailureAction::FallbackToOnDemand,
            "{message}"
        );
        assert_eq!(
            pooled_prepare_failure_action(CreateBootMode::Pool, &error, 1),
            PooledPrepareFailureAction::Propagate,
            "{message}"
        );
    }
}

#[test]
fn pooled_prepare_non_transport_failure_does_not_reclaim() {
    let policy_mismatch = ControllerError::service_unavailable(
        "pooled sandbox gateway confirmed a network policy that differs from the \
         request-resolved policy (sbx-mgr template cache may be stale); rolling back",
    );
    let owner_conflict =
        ControllerError::conflict("pooled sandbox metadata update failed: owner changed");

    assert_eq!(
        pooled_prepare_failure_action(CreateBootMode::Fallthrough, &policy_mismatch, 1),
        PooledPrepareFailureAction::FallbackToOnDemand
    );
    assert_eq!(
        pooled_prepare_failure_action(CreateBootMode::Fallthrough, &owner_conflict, 1),
        PooledPrepareFailureAction::FallbackToOnDemand
    );
}

#[test]
fn pooled_prepare_cancelled_deadline_does_not_reclaim() {
    let error = ControllerError::service_unavailable(
        "pooled sandbox metadata update failed: status: Cancelled, message: \"operation was canceled\"",
    );

    assert_eq!(
        pooled_prepare_failure_action(CreateBootMode::Fallthrough, &error, 1),
        PooledPrepareFailureAction::FallbackToOnDemand
    );
}

#[test]
fn create_runtime_from_request_canonicalizes_operator_spelling() {
    let (runtime, alias) = create_runtime_from_request(Some("firecracker")).unwrap();

    assert_eq!(runtime, RuntimeKind::Firecracker);
    assert_eq!(alias, "fc");
}

/// A pooled create whose claim is still held must not tell the caller to
/// retry; one whose claim was genuinely released must.
///
/// "Released" is narrower than "cleanup returned `Ok`", which is the trap this
/// pins: on the Kubernetes substrate cleanup succeeds by marking the slot
/// `cleanup_pending` and leaving a durable `paused` row, so its `Ok` is not a
/// release. Only `FinalizeSandboxDbDelete` is. Where the claim is still held a
/// retry mints a second sandbox and abandons the first, so the retryable
/// disposition has to go — including the `LockContention` kind, because the
/// public and ECW translators rebuild a retryable answer from the kind alone
/// before they look at the status.
#[test]
fn a_pooled_create_answers_retryable_only_when_its_claim_was_released() {
    let released = pooled_create_terminal_error(ControllerError::lock_contention(), true);
    assert_eq!(
        released.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "a genuinely released claim leaves nothing to duplicate, so the lost lock race stays retryable"
    );
    assert!(
        released.is_lock_contention(),
        "dropping the marker would let the translators re-label this as a fleet condition"
    );

    let still_held = pooled_create_terminal_error(ControllerError::lock_contention(), false);
    assert_eq!(
        still_held.status(),
        StatusCode::INTERNAL_SERVER_ERROR,
        "a retry here claims a second warm slot while the first stays live"
    );
    assert!(
        !still_held.is_lock_contention(),
        "the marker must go too — `without_retry_after` leaves it set, which is \
         exactly how a demoted error gets rebuilt into a retryable one"
    );
    assert!(
        still_held.retry_after_header().is_none(),
        "no pacing hint may survive either"
    );

    // An error that was never contention keeps its status, so the demotion
    // cannot quietly restate an unrelated failure as a 500. (It still clears
    // any pacing hint — the demotion is unconditional about that part.)
    let unrelated = pooled_create_terminal_error(ControllerError::not_found("gone"), false);
    assert_eq!(
        unrelated.status(),
        StatusCode::NOT_FOUND,
        "demotion must only strip a retryable disposition, not rewrite a status"
    );
    let (d2, s503, s500) = (
        Duration::from_secs(2),
        StatusCode::SERVICE_UNAVAILABLE,
        StatusCode::INTERNAL_SERVER_ERROR,
    );
    let e_unavail = ControllerError::service_unavailable("unavailable").with_retry_after(d2);
    let e_shed = ControllerError::rate_limited("shed").with_retry_after_header(d2);
    let e_lock = ControllerError::lock_contention();
    for (err, ok) in [
        (e_unavail, s503),
        (e_shed, StatusCode::TOO_MANY_REQUESTS),
        (e_lock, s503),
    ] {
        let rem = post_rollback_controller_error(err.clone(), true);
        let ret = post_rollback_controller_error(err, false);
        assert!(
            rem.status() == ok && rem.retry_after().is_none() && rem.retry_after_header().is_none()
        );
        assert!(ret.status() == s500 && !ret.is_lock_contention());
        assert!(ret.retry_after().is_none() && ret.retry_after_header().is_none());
    }
    let cf = post_rollback_controller_error(ControllerError::conflict("conflict"), false);
    assert_eq!(cf.status(), StatusCode::CONFLICT);
    macro_rules! step { [$($t:tt)*] => {{ $($t)* }}; }
    step![macro_rules! msg { [$($v:ident)*] => { [$($v { message: String::new() }),*] }; } macro_rules! adm { [$($k:ident : $c:expr => $s:ident)*] => { [$((AdmissionRejected { message: String::new(), retry_after: Some(Duration::from_secs(3)), kind: K::$k, live_cap: $c }, S::$s)),*] }; } macro_rules! oth { [$($v:ident : $($f:ident = $e:expr),+);+] => { [$($v { message: String::new(), $($f: $e),+ }),+] }; } use {crate::controllers::substrate::ActivationRejectionKind as K, StatusCode as S, SubstrateError::*}; let (att, s500, s503, pre, con, s501, f) = (pplx_space_sandbox_model::SandboxActivationAttemptId::new(), S::INTERNAL_SERVER_ERROR, S::SERVICE_UNAVAILABLE, S::PRECONDITION_FAILED, S::CONFLICT, S::NOT_IMPLEMENTED, on_demand_create_terminal_error); let (cases, no_h) = (|| msg![Unavailable KubeApiUnavailable SandboxNoPod Unschedulable RestoreUploadSettling RestoreSourcePending SuspendInFlight NodeDeleteNotAdmitted Cancelled LockContention].into_iter().chain(oth![Timeout: phase = None; NodeSealed: orphaned = false; NodeSealed: orphaned = true; RestoreInFlight: lease_remaining = Some(Duration::from_secs(2)); ActivationInFlight: lease_remaining = Duration::from_secs(1), same_target = false, owner_attempt_id = att]).map(|e| (e, s503)).chain(adm![NoFreeSlot:false=>SERVICE_UNAVAILABLE UnscheduledPodBacklog:false=>SERVICE_UNAVAILABLE RateLimited:false=>TOO_MANY_REQUESTS EmptyCluster:false=>TOO_MANY_REQUESTS LiveCap:true=>TOO_MANY_REQUESTS]), |e: &ControllerError| (e.retry_after(), e.retry_after_header(), e.retry_after_cause()) == (None, None, None)); for ((e_rem, exp), (e_ret, _)) in cases().zip(cases()) { let (rem, ret) = (f(e_rem, true), f(e_ret, false)); assert!(rem.status() == exp && no_h(&rem) && ret.status() == s500 && no_h(&ret) && !(ret.is_lock_contention() || ret.is_cluster_admission_rejection() || ret.is_live_cap_refusal())); } for (det, exp) in msg![NotFound InvalidRequest FailedPrecondition RestoreContextUnavailable Failed Conflict RetainedFilesystemOnlyCopy NodeTombstoned EvacuationClaimLost Unsupported].into_iter().zip([S::NOT_FOUND, S::BAD_REQUEST, pre, pre, s500, con, con, con, con, s501]) { let out = f(det, false); assert!(out.status() == exp && no_h(&out)); }]
}
