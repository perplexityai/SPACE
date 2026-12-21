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
}

#[test]
fn on_demand_create_and_post_rollback_errors_demote_when_sandbox_survives() {
    use crate::controllers::substrate::{ActivationRejectionKind as K, SubstrateError as E};
    use ControllerError as CE;
    use StatusCode as S;
    use pplx_space_sandbox_model::SandboxActivationAttemptId as AttId;

    let (s503, s429) = (S::SERVICE_UNAVAILABLE, S::TOO_MANY_REQUESTS);
    let (s500, s412, s409) = (
        S::INTERNAL_SERVER_ERROR,
        S::PRECONDITION_FAILED,
        S::CONFLICT,
    );
    let hint = Duration::from_secs(2);
    let no_hints = |e: &CE| {
        e.retry_after().is_none()
            && e.retry_after_header().is_none()
            && e.retry_after_cause().is_none()
    };
    for (err, exp) in [
        (CE::service_unavailable("u").with_retry_after(hint), s503),
        (CE::rate_limited("s").with_retry_after_header(hint), s429),
        (CE::lock_contention(), s503),
    ] {
        let rem = post_rollback_controller_error(err.clone(), true);
        let ret = post_rollback_controller_error(err, false);
        assert_eq!((rem.status(), ret.status()), (exp, s500));
        assert!(!ret.is_lock_contention() && no_hints(&rem) && no_hints(&ret));
    }
    let ce409 = post_rollback_controller_error(CE::conflict("c"), false);
    assert_eq!(ce409.status(), s409);

    let (att, att2) = (AttId::new(), AttId::new());
    let lc = ActivationLeaseCompletion {
        generation: 2,
        attempt_id: att2,
    };
    for (lc_in, rb_in, bg_in, exp) in [
        (None, Some((3, att)), Some(9), (Some(3), Some(att))),
        (Some(lc), Some((3, att)), Some(9), (Some(2), Some(att2))),
        (None, None, Some(5), (Some(5), None)),
    ] {
        assert_eq!(resolve_create_execution_fence(lc_in, rb_in, bg_in), exp);
    }
    let m = String::new;
    let rej = |kind, live_cap| E::AdmissionRejected {
        message: m(),
        retry_after: Some(hint),
        kind,
        live_cap,
    };
    let mk_transient = || {
        let retry_msg = "abandoned; retry".into();
        let tout = E::Timeout {
            message: m(),
            phase: None,
        };
        let rif = E::RestoreInFlight {
            message: m(),
            lease_remaining: Some(hint),
        };
        let aif = E::ActivationInFlight {
            message: m(),
            lease_remaining: hint,
            same_target: false,
            owner_attempt_id: att,
        };
        let u503 = [
            E::Unavailable { message: retry_msg },
            E::KubeApiUnavailable { message: m() },
            E::SandboxNoPod { message: m() },
            E::Unschedulable { message: m() },
            E::RestoreUploadSettling { message: m() },
            E::RestoreSourcePending { message: m() },
            E::SuspendInFlight { message: m() },
            E::NodeDeleteNotAdmitted { message: m() },
            E::Cancelled { message: m() },
            E::LockContention { message: m() },
            tout,
            E::NodeSealed {
                message: m(),
                orphaned: false,
            },
            E::NodeSealed {
                message: m(),
                orphaned: true,
            },
            rif,
            aif,
            rej(K::NoFreeSlot, false),
            rej(K::UnscheduledPodBacklog, false),
        ];
        let r429 = [
            rej(K::RateLimited, false),
            rej(K::EmptyCluster, false),
            rej(K::LiveCap, true),
        ];
        let m503 = u503.into_iter().map(|e| (e, s503));
        m503.chain(r429.into_iter().map(|e| (e, s429)))
            .collect::<Vec<_>>()
    };

    for ((e1, exp), (e2, _)) in mk_transient().into_iter().zip(mk_transient()) {
        let rem = on_demand_create_terminal_error(e1, true);
        let ret = on_demand_create_terminal_error(e2, false);
        assert_eq!((rem.status(), ret.status()), (exp, s500));
        assert!(no_hints(&rem) && no_hints(&ret) && !ret.to_string().ends_with("; retry"));
        let retry_kind = ret.is_lock_contention()
            || ret.is_cluster_admission_rejection()
            || ret.is_live_cap_refusal();
        assert!(!retry_kind);
    }

    for (det, exp) in [
        (E::NotFound { message: m() }, S::NOT_FOUND),
        (E::InvalidRequest { message: m() }, S::BAD_REQUEST),
        (E::FailedPrecondition { message: m() }, s412),
        (E::RestoreContextUnavailable { message: m() }, s412),
        (E::Failed { message: m() }, s500),
        (E::Conflict { message: m() }, s409),
        (E::RetainedFilesystemOnlyCopy { message: m() }, s409),
        (E::NodeTombstoned { message: m() }, s409),
        (E::EvacuationClaimLost { message: m() }, s409),
        (E::Unsupported { message: m() }, S::NOT_IMPLEMENTED),
    ] {
        let out = on_demand_create_terminal_error(det, false);
        assert!(out.status() == exp && no_hints(&out));
    }
}

#[test]
fn on_demand_create_gpu_capacity_clean_rollback_preserves_retry_after_header() {
    use crate::controllers::substrate::SubstrateError as E;
    use axum::http::header;
    use axum::response::IntoResponse;

    let clean = on_demand_create_terminal_error(
        E::GpuCapacityUnavailable {
            message: "GPU capacity unavailable".to_string(),
        },
        true,
    );
    assert_eq!(clean.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(
        clean.retry_after().is_none(),
        "clean rollback must not carry a same-sandbox convergence retry marker"
    );
    assert!(clean.retry_after_cause().is_none());
    assert!(
        clean.retry_after_header().is_some(),
        "clean rollback of GpuCapacityUnavailable must preserve header-only capacity Retry-After"
    );
    let response = clean.into_response();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(
        response.headers().get(header::RETRY_AFTER).is_some(),
        "HTTP 503 response must include Retry-After header"
    );

    let retained = on_demand_create_terminal_error(
        E::GpuCapacityUnavailable {
            message: "GPU capacity unavailable".to_string(),
        },
        false,
    );
    assert_eq!(retained.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(retained.retry_after().is_none());
    assert!(retained.retry_after_header().is_none());
    assert!(retained.retry_after_cause().is_none());
    let retained_response = retained.into_response();
    assert_eq!(
        retained_response.status(),
        StatusCode::INTERNAL_SERVER_ERROR
    );
    assert!(
        retained_response
            .headers()
            .get(header::RETRY_AFTER)
            .is_none()
    );
}

#[test]
fn validate_create_gpu_request_enforces_bounds_and_modes() {
    let base_req = || crate::models::CreateSandboxRequest {
        name: None,
        template: None,
        runtime: Some("gvisor".to_string()),
        boot_mode: None,
        env: Default::default(),
        metadata: Default::default(),
        vcpu: None,
        memory_mib: None,
        disk_mib: None,
        file_changes: None,
        auto_lifecycle: None,
        wait_until_ready: true,
        command_ready_wait: None,
        network_policy: None,
        node_pool: None,
        gpu_count: None,
        gpu_queue_name: None,
        gpu_priority_class: None,
        guest_config: None,
    };

    assert!(
        validate_create_gpu_request(&base_req(), CreateBootMode::Fallthrough, false)
            .unwrap()
            .is_none()
    );

    let mut gpu_req = base_req();
    gpu_req.gpu_count = Some(1);
    gpu_req.gpu_queue_name = Some("space-gpu-eval".to_string());
    gpu_req.gpu_priority_class = Some("space-gpu-preemptible".to_string());
    let spec = validate_create_gpu_request(&gpu_req, CreateBootMode::Cold, false)
        .unwrap()
        .expect("enabled gpu spec");
    assert_eq!(spec.gpu_count, 1);
    assert_eq!(spec.queue_name.as_deref(), Some("space-gpu-eval"));
    assert_eq!(
        spec.priority_class_name.as_deref(),
        Some("space-gpu-preemptible")
    );

    let mut too_many = base_req();
    too_many.gpu_count = Some(9);
    assert_eq!(
        validate_create_gpu_request(&too_many, CreateBootMode::Cold, false)
            .unwrap_err()
            .status(),
        StatusCode::BAD_REQUEST
    );

    assert_eq!(
        validate_create_gpu_request(&gpu_req, CreateBootMode::Pool, false)
            .unwrap_err()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        validate_create_gpu_request(&gpu_req, CreateBootMode::BaseSnapshot, false)
            .unwrap_err()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        validate_create_gpu_request(&gpu_req, CreateBootMode::Cold, true)
            .unwrap_err()
            .status(),
        StatusCode::BAD_REQUEST
    );

    let mut queue_only = base_req();
    queue_only.gpu_queue_name = Some("space-gpu-eval".to_string());
    assert_eq!(
        validate_create_gpu_request(&queue_only, CreateBootMode::Cold, false)
            .unwrap_err()
            .status(),
        StatusCode::BAD_REQUEST
    );

    assert!(pool_bypass_observation(false, false, true).is_some());
    assert!(pool_bypass_observation(false, false, false).is_none());
}
