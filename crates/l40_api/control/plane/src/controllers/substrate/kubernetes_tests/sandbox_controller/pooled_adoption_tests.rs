//! `prepare_pooled_execution` failures that the sandbox controller's
//! `pooled_prepare_error_is_reclaimable` classifies.

use std::time::Duration;

use axum::http::StatusCode;
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_node_api_sim::{ScriptedReply, ScriptedWorkerConfig, start_scripted_worker};
use pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox;
use tokio::time::Instant;

use crate::controllers::sandbox::pooled_prepare_error_is_reclaimable;
use crate::controllers::substrate::kubernetes::test_fixtures::adapter_characterization_tests::TestResult;
use crate::controllers::substrate::kubernetes::test_fixtures::pooled_adoption::{
    PREPARE_TIMEOUT, PooledInputs, SET_AUTO_LIFECYCLE, SET_NETWORK_POLICY, SETUP_STEPS,
    SPACED_WAIT_READY, UPDATE, WAKE, client_deadline, emit_policy_refs,
    insert_claimed_pool_execution, network_policy_confirmed, network_policy_installed, prepare,
    set_pooled_command_ready_budget, started_setup, substrate_with_claimed_pod_store,
    substrate_without_store, with_reply,
};

/// Zero-hint rate limits that spend the node-api client's whole retry count.
const RATE_LIMITS: usize =
    pplx_space_common_grpc::DEFAULT_TCP_GRPC_CONNECT_RETRY_POLICY.max_retries;

#[derive(Debug)]
enum SetupFailure {
    Update(tonic::Status),
    NetworkPolicy(tonic::Status),
    /// The node rate-limits the policy update with a zero retry hint until
    /// the client's retry count is spent, then fails it with this status.
    NetworkPolicyAfterRateLimits(tonic::Status),
    /// The gateway confirmed a policy other than the request-resolved one.
    NetworkPolicyMismatch,
    /// The gateway confirmed the request-resolved policy under another
    /// owner's policy reference.
    NetworkPolicyRefMismatch,
    AutoLifecycle(tonic::Status),
}

/// Each failed setup step stops the adoption: no later step runs and no Wake
/// is sent, even though the node would acknowledge one. The status, and
/// whether the create path's classifier reads the error as reclaimable, are
/// what its in-place retry and re-claim decisions act on.
#[rstest::rstest]
#[case::owner_changed(
    SetupFailure::Update(tonic::Status::failed_precondition("sandbox owner changed")),
    StatusCode::CONFLICT,
    false
)]
#[case::update_deadline(
    SetupFailure::Update(client_deadline("update_sandbox")),
    StatusCode::SERVICE_UNAVAILABLE,
    true
)]
// What node-api relays when its sandbox-manager connection closes under a
// queued request. Without its local "transport error" source the retrying
// client does not replay it.
#[case::update_cancelled(
    SetupFailure::Update(tonic::Status::cancelled("operation was canceled")),
    StatusCode::REQUEST_TIMEOUT,
    false
)]
#[case::update_internal(
    SetupFailure::Update(tonic::Status::internal("sandbox update failed")),
    StatusCode::INTERNAL_SERVER_ERROR,
    false
)]
#[case::policy_conflict(
    SetupFailure::NetworkPolicy(tonic::Status::failed_precondition("policy generation is stale")),
    StatusCode::CONFLICT,
    false
)]
#[case::policy_rejected(
    SetupFailure::NetworkPolicy(tonic::Status::invalid_argument("policy is invalid")),
    StatusCode::INTERNAL_SERVER_ERROR,
    false
)]
#[case::policy_template_dependency_aborted(
    SetupFailure::NetworkPolicy(pplx_space_sbx_mgr_client::template_policy_dependency_status(
        tonic::Status::aborted("template goaway default changed")
    )),
    StatusCode::SERVICE_UNAVAILABLE,
    false
)]
#[case::policy_aborted_unmarked(
    SetupFailure::NetworkPolicy(tonic::Status::aborted("unexpected abort")),
    StatusCode::INTERNAL_SERVER_ERROR,
    false
)]
// Zero-hint rate limits replay immediately but count against the client's
// retry limit, so the `Unavailable` that follows them comes back unreplayed
// well inside the setup budget.
#[case::policy_unavailable_after_rate_limits(
    SetupFailure::NetworkPolicyAfterRateLimits(tonic::Status::unavailable(
        "synchronous network policy update requires a live net-gateway"
    )),
    StatusCode::SERVICE_UNAVAILABLE,
    true
)]
#[case::policy_mismatch(
    SetupFailure::NetworkPolicyMismatch,
    StatusCode::SERVICE_UNAVAILABLE,
    false
)]
#[case::policy_reference_mismatch(
    SetupFailure::NetworkPolicyRefMismatch,
    StatusCode::SERVICE_UNAVAILABLE,
    false
)]
#[case::auto_lifecycle_deadline(
    SetupFailure::AutoLifecycle(client_deadline("set_sandbox_auto_lifecycle_policy")),
    StatusCode::SERVICE_UNAVAILABLE,
    true
)]
#[tokio::test(flavor = "current_thread")]
async fn pooled_adoption_stops_at_a_failed_setup_step(
    #[case] failure: SetupFailure,
    #[case] expected_status: StatusCode,
    #[case] reclaimable: bool,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let inputs = PooledInputs::new();
    assert_ne!(
        inputs.create.template_policy,
        NetworkPolicyV1::allow_all(),
        "the mismatch case needs a policy distinct from the request's"
    );
    let (failed_step, reply) = match &failure {
        SetupFailure::Update(status) => (UPDATE, ScriptedReply::Status(status.clone())),
        SetupFailure::NetworkPolicy(status) => {
            (SET_NETWORK_POLICY, ScriptedReply::Status(status.clone()))
        }
        SetupFailure::NetworkPolicyAfterRateLimits(status) => {
            let rate_limited = pplx_space_common_grpc::rate_limited_status(
                "UDS gRPC request-rate limit exceeded; retry_after_ms=0",
                Some(std::time::Duration::ZERO),
            );
            let replies = std::iter::repeat_n(ScriptedReply::Status(rate_limited), RATE_LIMITS)
                .chain([ScriptedReply::Status(status.clone())])
                .collect();
            (SET_NETWORK_POLICY, ScriptedReply::Sequence(replies))
        }
        SetupFailure::NetworkPolicyMismatch => (
            SET_NETWORK_POLICY,
            network_policy_confirmed(&NetworkPolicyV1::allow_all()),
        ),
        SetupFailure::NetworkPolicyRefMismatch => (
            SET_NETWORK_POLICY,
            network_policy_installed(
                &inputs.create.template_policy,
                &format!(
                    "cluster:template:other:generation:7:sha256:{}",
                    "0".repeat(64)
                ),
            ),
        ),
        SetupFailure::AutoLifecycle(status) => {
            (SET_AUTO_LIFECYCLE, ScriptedReply::Status(status.clone()))
        }
    };
    let worker = start_scripted_worker(ScriptedWorkerConfig::new(with_reply(
        inputs.accepted(),
        failed_step,
        reply,
    )))
    .await?;

    let mut substrate = substrate_without_store(worker.port);
    if let SetupFailure::NetworkPolicyRefMismatch = &failure {
        emit_policy_refs(&mut substrate);
    }
    let error = prepare(&substrate, &inputs, false)
        .await
        .expect_err("a failed setup step must fail the adoption");

    assert_eq!(error.status(), expected_status, "{failure:?}: {error:?}");
    assert_eq!(
        pooled_prepare_error_is_reclaimable(&error),
        reclaimable,
        "{failure:?}: reclaimable: {error}"
    );
    assert!(
        !worker.received(failed_step).is_empty(),
        "{failure:?}: the failing step must have been reached"
    );
    if let SetupFailure::NetworkPolicyAfterRateLimits(_) = &failure {
        assert_eq!(
            worker.received(SET_NETWORK_POLICY).len(),
            RATE_LIMITS + 1,
            "every rate limit was replayed and the final status was not"
        );
    }
    let later_steps = SETUP_STEPS
        .iter()
        .skip_while(|step| **step != failed_step)
        .skip(1);
    for later_step in later_steps.chain([&WAKE]) {
        assert!(
            worker.received(later_step).is_empty(),
            "{failure:?}: {later_step} must not run after a failed step"
        );
    }
    Ok(())
}

#[derive(Debug, Clone, Copy)]
enum RouteAdoption {
    Succeeds,
    Fails,
    FailsReclaimably,
}

/// Route adoption succeeds only on a Wake acknowledgement. The acknowledged
/// identity must carry the node id when the worker advertises split operation
/// receipts; an older worker may omit it.
#[rstest::rstest]
#[case::capable_worker_must_report_its_node(true, false, RouteAdoption::Fails)]
#[case::older_worker_may_omit_its_node(false, false, RouteAdoption::Succeeds)]
#[case::wake_deadline_is_reclaimable(false, true, RouteAdoption::FailsReclaimably)]
#[tokio::test(flavor = "current_thread")]
async fn pooled_route_adoption_requires_a_complete_acknowledgement(
    #[case] advertise_operation_receipts: bool,
    #[case] wake_times_out: bool,
    #[case] expected: RouteAdoption,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let inputs = PooledInputs::new();
    let wake = if wake_times_out {
        ScriptedReply::Status(client_deadline("wake_sandbox"))
    } else {
        inputs.route_adoption_ack(None)
    };
    let worker = start_scripted_worker(ScriptedWorkerConfig {
        advertise_operation_receipts,
        ..ScriptedWorkerConfig::new(with_reply(inputs.accepted(), WAKE, wake))
    })
    .await?;

    let outcome = prepare(&substrate_without_store(worker.port), &inputs, false).await;

    match (expected, &outcome) {
        (RouteAdoption::Succeeds, Ok(())) => {}
        (RouteAdoption::Fails, Err(error)) => {
            assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE, "{error:?}");
            assert!(
                !pooled_prepare_error_is_reclaimable(error),
                "the create path must not reclaim: {error}"
            );
        }
        (RouteAdoption::FailsReclaimably, Err(error)) => {
            assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE, "{error:?}");
            assert!(
                pooled_prepare_error_is_reclaimable(error),
                "the create path must reclaim: {error}"
            );
        }
        (expected, outcome) => panic!("expected {expected:?}, got {outcome:?}"),
    }
    assert!(!worker.received(WAKE).is_empty(), "the Wake must be sent");
    Ok(())
}

/// A started adoption whose guest never reports command readiness after the
/// pool's Wake gives up at the adoption's own readiness cap, not at the end of
/// the create's readiness budget, so a fallthrough create reaches its cold
/// create without that stall. The timeout stays non-reclaimable.
#[tokio::test(flavor = "current_thread")]
async fn started_pooled_adoption_stops_waiting_for_a_never_ready_guest_at_its_cap() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let inputs = PooledInputs::new();
    insert_unplaced_k8s_sandbox(&db.pool, inputs.claim.sandbox_id, "started").await?;
    insert_claimed_pool_execution(&db.pool, &inputs.claim, inputs.claim.pool_slot_id).await?;
    // The node holds every probe for a guest that is not ready.
    let worker = start_scripted_worker(ScriptedWorkerConfig::new(with_reply(
        started_setup(&inputs),
        SPACED_WAIT_READY,
        ScriptedReply::Hang,
    )))
    .await?;
    let mut substrate = substrate_with_claimed_pod_store(&db.pool, worker.port);
    set_pooled_command_ready_budget(&mut substrate, Duration::from_millis(300));

    let started = Instant::now();
    let outcome = prepare(&substrate, &inputs, true).await;

    let Err(error) = outcome else {
        panic!("a guest that never reports ready must fail the adoption");
    };
    assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE, "{error:?}");
    assert!(
        !pooled_prepare_error_is_reclaimable(&error),
        "the create path must not spend another readiness wait on this pod: {error}"
    );
    assert!(
        started.elapsed() < PREPARE_TIMEOUT,
        "the adoption's readiness cap, not the create's budget, must end the wait"
    );
    assert!(!worker.received(SPACED_WAIT_READY).is_empty());
    Ok(())
}
