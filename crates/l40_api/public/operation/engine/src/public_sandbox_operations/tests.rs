use std::collections::BTreeMap;
use uuid::Uuid;

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_execution_spec::RuntimeKind;
use pplx_space_public_api::{
    OperationId, OperationState, PublicSandboxMetadataValue,
    SandboxResources as PublicSandboxResources,
};
use pplx_space_template_model::TemplateReference;

use super::*;

fn claimed_create_operation() -> ClaimedPublicOperation {
    ClaimedPublicOperation {
        id: OperationId::new(),
        org_id: OrgId::new(),
        actor_user_id: Some(UserId::new()),
        api_product: ApiProduct::Native,
        kind: OperationKind::CreateSandbox,
        target_type: None,
        target_id: None,
        payload: serde_json::json!({}),
        attempts: 1,
        claim_generation: 1,
        traceparent: None,
        age_at_first_claim_secs: None,
    }
}

#[test]
fn generic_429_is_not_marked_admission_backpressure() {
    // A generic rate-limited controller 429 (no cluster-admission cause)
    // must NOT be treated as backpressure — otherwise the dispatcher would
    // re-queue it forever without ever exhausting the transient-error
    // budget. Backpressure keys off the admission cause, not the status.
    let op = claimed_create_operation();
    let err = ControllerError::rate_limited("slow down")
        .with_retry_after_header(std::time::Duration::from_secs(1));
    let result = controller_error_result(&op, err);
    assert_eq!(
        result.requeue_reason,
        PublicOperationRequeueReason::TransientFailure
    );
}

/// A node drain's refusal, from each place that builds it, defers the retry:
/// it spends no attempt, and carries the drain's error for the driver to
/// record if the deferral window or the age deadline ends the wait.
#[test]
fn a_node_drain_refusal_defers_without_spending_an_attempt() {
    use pplx_space_substrate::SubstrateError;
    let op = claimed_create_operation();
    for (producer, error) in [
        (
            "drain gate",
            ControllerError::node_draining("sandbox cannot wake yet: under a node drain"),
        ),
        (
            "sealed node, substrate",
            ControllerError::from(SubstrateError::NodeSealed {
                message: "sandbox cannot be woken yet: its node is draining".to_owned(),
                orphaned: false,
            }),
        ),
    ] {
        let message = error.to_string();
        let result = controller_error_result(&op, error);
        assert_eq!(result.state, OperationState::Queued, "{producer}");
        assert_eq!(
            result.requeue_reason,
            PublicOperationRequeueReason::RetryDeferred,
            "{producer}"
        );
        assert!(result.requeue_reason.preserves_retry_budget(), "{producer}");
        assert_eq!(
            result.retry_after,
            Some(pplx_space_substrate::controller_error::NODE_DRAIN_RETRY_AFTER),
            "{producer}"
        );
        assert_eq!(
            result.terminal_error_code,
            Some(PublicErrorCode::ServiceUnavailable),
            "{producer}"
        );
        let terminal = result.terminal_error_json.expect("a carried error");
        assert_eq!(terminal["cause"], NODE_DRAINING_V2_CAUSE, "{producer}");
        assert_eq!(terminal["message"], message, "{producer}");
    }
}

/// A 503 with a `Retry-After` that isn't a drain's still spends the retry
/// budget and carries no error of its own.
#[test]
fn a_non_drain_503_with_retry_after_still_spends_an_attempt() {
    use pplx_space_substrate::SubstrateError;
    let op = claimed_create_operation();
    for (case, error) in [
        (
            "header-only 503",
            ControllerError::service_unavailable("busy").with_retry_after_header(
                pplx_space_substrate::controller_error::NODE_DRAIN_RETRY_AFTER,
            ),
        ),
        ("lock contention", ControllerError::lock_contention()),
        (
            "unschedulable",
            ControllerError::from(SubstrateError::Unschedulable {
                message: "no node fits".to_owned(),
            }),
        ),
    ] {
        assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE, "{case}");
        assert!(error.retry_after_header().is_some(), "{case}");
        let result = controller_error_result(&op, error);
        assert_eq!(result.state, OperationState::Queued, "{case}");
        assert_eq!(
            result.requeue_reason,
            PublicOperationRequeueReason::TransientFailure,
            "{case}"
        );
        assert!(!result.requeue_reason.preserves_retry_budget(), "{case}");
        assert_eq!(result.terminal_error_code, None, "{case}");
        assert_eq!(result.terminal_error_json, None, "{case}");
    }
}

/// A drain's refusal until the node is undrained (a stop, a kill or a
/// rollback without restart, a call on a stopped sandbox, a wake an
/// orphaned seal refuses, or a sealed node's own refusal of a call past the
/// drain gate) is not deferred: it spends an attempt, and still carries the
/// drain's error for the driver to record when the budget runs out.
#[test]
fn a_refusal_until_the_undrain_spends_an_attempt_with_the_drains_error() {
    use pplx_space_substrate::SubstrateError;
    let op = claimed_create_operation();
    let sealed_status = tonic::Status::failed_precondition(format!(
        "{}: synthetic node",
        pplx_space_rpc_contracts::wake_signals::ACTIVATIONS_SEALED_MARKER
    ));
    for (producer, error) in [
        (
            "orphaned seal, substrate",
            ControllerError::from(SubstrateError::NodeSealed {
                message: "sandbox cannot be woken yet: its node is draining".to_owned(),
                orphaned: true,
            }),
        ),
        (
            "stop gate",
            ControllerError::node_draining_until_undrained(
                "sandbox cannot stop yet: retry once the node is undrained",
            ),
        ),
        (
            "rollback gate",
            pplx_space_sandbox_lifecycle::drain_gate::drain_refusal(
                pplx_space_sandbox_lifecycle::action::SandboxAction::Rollback,
                pplx_space_node_model::NodeDrain::V2 {
                    phase: pplx_space_node_drain::V2DrainPhase::Draining,
                },
                false,
                true,
            ),
        ),
        ("sealed node, worker", ControllerError::from(sealed_status)),
    ] {
        let message = error.to_string();
        let result = controller_error_result(&op, error);
        assert_eq!(result.state, OperationState::Queued, "{producer}");
        assert_eq!(
            result.requeue_reason,
            PublicOperationRequeueReason::TransientFailure,
            "{producer}"
        );
        assert!(
            !result.requeue_reason.preserves_retry_budget(),
            "{producer}"
        );
        assert_eq!(
            result.retry_after,
            Some(pplx_space_substrate::controller_error::NODE_DRAIN_RETRY_AFTER),
            "{producer}"
        );
        assert_eq!(
            result.terminal_error_code,
            Some(PublicErrorCode::ServiceUnavailable),
            "{producer}"
        );
        let terminal = result.terminal_error_json.expect("a carried error");
        assert_eq!(terminal["cause"], NODE_DRAINING_V2_CAUSE, "{producer}");
        assert_eq!(terminal["message"], message, "{producer}");
    }
}

#[test]
fn cluster_admission_429_is_marked_backpressure() {
    let op = claimed_create_operation();
    let err = ControllerError::rate_limited("cluster admission rate limited")
        .with_retry_after_header(std::time::Duration::from_secs(1))
        .with_retry_after_cause(ControllerRetryAfterCause::ClusterActivationAdmission);
    let result = controller_error_result(&op, err);
    assert_eq!(
        result.requeue_reason,
        PublicOperationRequeueReason::ActivationBackpressure
    );
}

/// Each activation-admission refusal requeues the create the way its kind
/// says: only the shared bucket is backpressure, and the capacity refusals
/// spend the transient-error budget. The hint is the admission's own.
#[test]
fn activation_rejection_kinds_requeue_as_their_kind_says() {
    use pplx_space_substrate::ActivationRejectionKind;
    let op = claimed_create_operation();
    let hint = std::time::Duration::from_secs(4);
    for (kind, reason) in [
        (
            ActivationRejectionKind::RateLimited,
            PublicOperationRequeueReason::ActivationBackpressure,
        ),
        (
            ActivationRejectionKind::EmptyCluster,
            PublicOperationRequeueReason::TransientFailure,
        ),
        (
            ActivationRejectionKind::NoFreeSlot,
            PublicOperationRequeueReason::TransientFailure,
        ),
        (
            ActivationRejectionKind::UnscheduledPodBacklog,
            PublicOperationRequeueReason::TransientFailure,
        ),
        (
            ActivationRejectionKind::LiveCap,
            PublicOperationRequeueReason::TransientFailure,
        ),
    ] {
        match kind {
            ActivationRejectionKind::RateLimited
            | ActivationRejectionKind::EmptyCluster
            | ActivationRejectionKind::NoFreeSlot
            | ActivationRejectionKind::UnscheduledPodBacklog
            | ActivationRejectionKind::LiveCap => {}
        }
        let result = controller_error_result(
            &op,
            kind.controller_error("refused".to_string(), Some(hint)),
        );
        assert_eq!(result.requeue_reason, reason, "{kind:?}");
        assert_eq!(result.retry_after, Some(hint), "{kind:?}");
    }
}

#[test]
fn controller_create_request_uses_public_contract_defaults() {
    let controller = controller_create_request(public_create_request(), None);

    assert_eq!(controller.name.as_deref(), Some("native-create"));
    assert_eq!(controller.runtime.as_deref(), Some("fc"));
    assert_eq!(controller.boot_mode, None);
    // The operation succeeds once the guest answers, or once it has waited
    // the Native create's bound for it.
    assert!(controller.wait_until_ready);
    assert_eq!(
        controller.command_ready_wait,
        Some(NATIVE_CREATE_COMMAND_READY_WAIT)
    );
    assert_eq!(controller.vcpu, Some(2));
    assert_eq!(controller.memory_mib, Some(1024));
    assert_eq!(controller.disk_mib, None);
    assert_eq!(
        controller
            .network_policy
            .as_ref()
            .map(pplx_space_net_common::NetworkPolicyV1::default_action),
        Some(pplx_space_net_common::EgressDefaultAction::Allow)
    );
    assert_eq!(
        controller.metadata.get("owner"),
        Some(&ControllerSandboxMetadataValue::String(
            "native".to_string()
        )),
    );
    assert_eq!(
        controller.metadata.get("attempt"),
        Some(&ControllerSandboxMetadataValue::Number(1)),
    );
    assert_eq!(
        controller.metadata.get("debug"),
        Some(&ControllerSandboxMetadataValue::Bool(true)),
    );
    // The public contract never pins a pool.
    assert_eq!(controller.node_pool, None);
}

#[test]
fn controller_create_request_threads_node_pool() {
    let pool = NodePoolName::parse("isolated-test-pool").unwrap();
    let controller = controller_create_request(public_create_request(), Some(pool.clone()));
    assert_eq!(controller.node_pool, Some(pool));
}

#[test]
fn create_operation_payload_is_wire_compatible_with_old_shape() {
    // Unpinned payloads must serialize byte-identically to a pre-placement
    // producer: no `node_pool` key at all, so old executors accept them.
    let unpinned = CreateSandboxOperationPayload {
        sandbox_id: PublicSandboxId::new(),
        request: public_create_request(),
        node_pool: None,
        federated_create: None,
        pool_claim: None,
        metric_client_id: None,
        requested_by_user_id: None,
    };
    let value = serde_json::to_value(&unpinned).unwrap();
    assert!(
        value.get("node_pool").is_none(),
        "unpinned payload must omit node_pool: {value}"
    );
    assert!(
        value.get("metric_client_id").is_none(),
        "unattributed payload must remain readable by old executors: {value}"
    );

    // An old-shape payload (no key) deserializes via serde(default).
    let roundtrip: CreateSandboxOperationPayload = serde_json::from_value(value).unwrap();
    assert_eq!(roundtrip.node_pool, None);
    assert_eq!(roundtrip.metric_client_id, None);

    // Attributed, it round-trips, and an executor from before the field
    // refuses it, so producers write it only once every executor reads it.
    let attributed = CreateSandboxOperationPayload {
        metric_client_id: Some("test-client".to_owned()),
        ..unpinned
    };
    let attributed_value = serde_json::to_value(&attributed).unwrap();
    assert_eq!(
        attributed_value
            .get("metric_client_id")
            .and_then(|v| v.as_str()),
        Some("test-client")
    );
    let roundtrip: CreateSandboxOperationPayload =
        serde_json::from_value(attributed_value.clone()).unwrap();
    assert_eq!(roundtrip.metric_client_id.as_deref(), Some("test-client"));
    assert!(
        serde_json::from_value::<PreRequesterCreateOperationPayload>(attributed_value).is_err()
    );

    // A pin adds the key (rejected by an old deny_unknown_fields executor —
    // the consumer-first rollout precondition).
    let pinned = CreateSandboxOperationPayload {
        sandbox_id: PublicSandboxId::new(),
        request: public_create_request(),
        node_pool: Some(NodePoolName::parse("isolated-test-pool").unwrap()),
        federated_create: None,
        pool_claim: None,
        metric_client_id: None,
        requested_by_user_id: None,
    };
    let pinned_value = serde_json::to_value(&pinned).unwrap();
    assert_eq!(
        pinned_value.get("node_pool").and_then(|v| v.as_str()),
        Some("isolated-test-pool")
    );
}

/// The create payload as executors from before `requested_by_user_id` parse
/// it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
struct PreRequesterCreateOperationPayload {
    sandbox_id: PublicSandboxId,
    request: pplx_space_public_api::CreateSandboxRequest,
    #[serde(default)]
    node_pool: Option<NodePoolName>,
    #[serde(default)]
    federated_create: Option<crate::fork_operations::ForkFederatedCreateContext>,
    #[serde(default)]
    pool_claim: Option<CreateSandboxPoolClaim>,
}

#[test]
fn create_payload_without_a_requester_is_wire_compatible_with_old_shape() {
    let payload = |requested_by_user_id| CreateSandboxOperationPayload {
        sandbox_id: PublicSandboxId::new(),
        request: public_create_request(),
        node_pool: None,
        federated_create: None,
        pool_claim: None,
        metric_client_id: None,
        requested_by_user_id,
    };

    // Unrecorded, an older executor parses the payload, and an old payload
    // parses here with no requester.
    let unrecorded = payload(None).into_json();
    assert!(
        unrecorded.get("requested_by_user_id").is_none(),
        "{unrecorded}"
    );
    serde_json::from_value::<PreRequesterCreateOperationPayload>(unrecorded.clone()).unwrap();
    let parsed: CreateSandboxOperationPayload = serde_json::from_value(unrecorded).unwrap();
    assert_eq!(parsed.requested_by_user_id, None);

    // Recorded, it round-trips, and an older executor refuses it: the
    // consumer-first precondition `ADMIN_CREATE_REQUESTED_BY_ENV` guards.
    let admin = UserId::new();
    let recorded = payload(Some(admin)).into_json();
    let parsed: CreateSandboxOperationPayload = serde_json::from_value(recorded.clone()).unwrap();
    assert_eq!(parsed.requested_by_user_id, Some(admin));
    assert!(serde_json::from_value::<PreRequesterCreateOperationPayload>(recorded).is_err());
}

/// The wake payload as executors from before `wake_activity` parse it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
struct PreActivityLifecycleOperationPayload {
    sandbox_id: PublicSandboxId,
    action: SandboxLifecycleAction,
    #[serde(default)]
    rollback: Option<RollbackSandboxRequest>,
}

#[test]
fn wake_payload_without_an_activity_is_wire_compatible_with_old_shape() {
    let payload = |wake_activity| {
        SandboxLifecycleOperationPayload {
            sandbox_id: PublicSandboxId::new(),
            action: SandboxLifecycleAction::Wake,
            rollback: None,
            wake_activity,
        }
        .into_json()
    };

    // With the record off, an older executor parses the system's wake.
    let unrecorded = payload(None);
    assert_eq!(
        unrecorded.as_object().map(|object| object.len()),
        Some(2),
        "{unrecorded}"
    );
    serde_json::from_value::<PreActivityLifecycleOperationPayload>(unrecorded).unwrap();

    // An older API's wake parses here, recording no activity.
    let old = serde_json::json!({ "sandbox_id": PublicSandboxId::new(), "action": "wake" });
    let parsed: SandboxLifecycleOperationPayload = serde_json::from_value(old).unwrap();
    assert_eq!(parsed.wake_activity, None);

    // A recorded activity is a key an older executor rejects, so it waits
    // for every executor to read it (`IMPLICIT_WAKE_ACTIVITY_ENV`).
    for activity in [ImplicitWakeActivity::Command, ImplicitWakeActivity::Access] {
        let recorded = payload(Some(activity));
        let parsed: SandboxLifecycleOperationPayload =
            serde_json::from_value(recorded.clone()).unwrap();
        assert_eq!(parsed.wake_activity, Some(activity));
        assert!(serde_json::from_value::<PreActivityLifecycleOperationPayload>(recorded).is_err());
    }
}

#[test]
fn controller_update_request_uses_public_contract_fields() {
    let controller = controller_update_request(public_update_request());

    assert_eq!(controller.vcpu, Some(4));
    assert_eq!(controller.memory_mib, Some(2048));
    assert_eq!(controller.pids_max, None);
    match controller.network_policy.as_ref() {
        Some(ControllerSandboxNetworkPolicyPatch::Set { policy }) => {
            assert_eq!(
                policy.default_action(),
                pplx_space_net_common::EgressDefaultAction::Deny
            );
        }
        Some(ControllerSandboxNetworkPolicyPatch::InheritTemplateDefault) | None => {
            panic!("expected network policy set patch")
        }
    }
    assert_eq!(
        controller
            .metadata
            .as_ref()
            .and_then(|metadata| metadata.get("owner")),
        Some(&ControllerSandboxMetadataValue::String(
            "updated".to_string()
        )),
    );
}

#[test]
fn lifecycle_projection_hides_internal_started_label() {
    assert_eq!(
        public_lifecycle_state("started").unwrap(),
        SandboxLifecycleState::Running,
    );
    assert_eq!(
        public_lifecycle_state("checkpointing").unwrap(),
        SandboxLifecycleState::Suspending,
    );
    assert_eq!(
        public_lifecycle_state("creating").unwrap(),
        SandboxLifecycleState::Creating,
    );
    public_lifecycle_state("renamed").unwrap_err();
}

#[test]
fn completed_lifecycle_target_state_accepts_idempotent_targets() {
    assert_eq!(
        completed_lifecycle_target_state(
            SandboxLifecycleAction::Start,
            SandboxLifecycleState::Running
        ),
        Some(SandboxLifecycleState::Running),
    );
    assert_eq!(
        completed_lifecycle_target_state(
            SandboxLifecycleAction::Wake,
            SandboxLifecycleState::Running
        ),
        Some(SandboxLifecycleState::Running),
    );
    assert_eq!(
        completed_lifecycle_target_state(
            SandboxLifecycleAction::Resume,
            SandboxLifecycleState::Running
        ),
        Some(SandboxLifecycleState::Running),
    );
    assert_eq!(
        completed_lifecycle_target_state(
            SandboxLifecycleAction::Restore,
            SandboxLifecycleState::Running
        ),
        Some(SandboxLifecycleState::Running),
    );
    assert_eq!(
        completed_lifecycle_target_state(
            SandboxLifecycleAction::Pause,
            SandboxLifecycleState::Paused
        ),
        Some(SandboxLifecycleState::Paused),
    );
    assert_eq!(
        completed_lifecycle_target_state(
            SandboxLifecycleAction::Suspend,
            SandboxLifecycleState::Suspended
        ),
        Some(SandboxLifecycleState::Suspended),
    );
    assert_eq!(
        completed_lifecycle_target_state(
            SandboxLifecycleAction::Stop,
            SandboxLifecycleState::Stopped
        ),
        Some(SandboxLifecycleState::Stopped),
    );
    assert_eq!(
        completed_lifecycle_target_state(
            SandboxLifecycleAction::Kill,
            SandboxLifecycleState::Stopped
        ),
        Some(SandboxLifecycleState::Stopped),
    );
}

#[test]
fn firecracker_snapshot_restore_incompatibility_is_terminal() {
    let operation = claimed_create_operation();
    let error = ControllerError::internal(
        "node-api start error: code: 'Internal error', message: \
         \"load snapshot failed: Firecracker API PUT /snapshot/load: 400 Bad Request - \
         {\\\"fault_message\\\":\\\"Load snapshot error: Failed to restore from snapshot: \
         Failed to build microVM from snapshot: Failed to restore vCPUs: \
         Failed to run action on vcpu: Failed to set KVM vcpu xcrs: \
         Invalid argument (os error 22)\\\"}\"",
    );

    let result = controller_error_result(&operation, error);

    assert_eq!(result.state, OperationState::Failed);
    assert_eq!(
        result.terminal_error_code,
        Some(PublicErrorCode::FailedPrecondition)
    );
    assert_eq!(result.retry_after, None);
}

#[test]
fn create_precondition_is_terminal_with_controller_evidence() {
    let operation = claimed_create_operation();
    let evidence = "federated service grant is required";
    let error = ControllerError::from(pplx_space_substrate::SubstrateError::FailedPrecondition {
        message: evidence.to_string(),
    });

    let result = controller_error_result(&operation, error);

    assert_eq!(result.state, OperationState::Failed);
    assert_eq!(
        result.terminal_error_code,
        Some(PublicErrorCode::FailedPrecondition)
    );
    assert_eq!(result.retry_after, None);
    assert_eq!(
        result
            .terminal_error_json
            .as_ref()
            .and_then(|error| error.get("message"))
            .and_then(serde_json::Value::as_str),
        Some(evidence)
    );
}

/// A template release miss fails the create with a template-specific code and
/// a reason per cause; any other not-found keeps the generic dependency answer.
#[test]
fn create_from_a_template_with_no_release_fails_with_its_own_reason() {
    use pplx_space_substrate::controller_error::TemplateReleaseMiss;
    let operation = claimed_create_operation();
    let message = "no release found for template 'synthetic' runtime 'fc' tag 'latest'";
    for (error, code, progress, reason) in [
        (
            ControllerError::not_found(message)
                .with_template_release_miss(TemplateReleaseMiss::NoRelease),
            PublicErrorCode::FailedPrecondition,
            "template has no published release",
            Some(TEMPLATE_HAS_NO_RELEASE_REASON),
        ),
        (
            ControllerError::not_found(message)
                .with_template_release_miss(TemplateReleaseMiss::NoMatchingRelease),
            PublicErrorCode::FailedPrecondition,
            "no template release matches the requested tag or digest and runtime",
            Some(TEMPLATE_RELEASE_NOT_FOUND_REASON),
        ),
        (
            ControllerError::not_found(message),
            PublicErrorCode::NotFound,
            "sandbox create dependency was not found",
            None,
        ),
    ] {
        let result = controller_error_result(&operation, error);

        assert_eq!(result.state, OperationState::Failed);
        assert_eq!(result.terminal_error_code, Some(code));
        assert_eq!(result.progress_message, progress);
        let terminal = result.terminal_error_json.expect("terminal error");
        assert_eq!(terminal["message"], message);
        assert_eq!(terminal.get("reason").and_then(|r| r.as_str()), reason);
    }
}

#[test]
fn completed_lifecycle_target_state_rejects_active_transitions() {
    assert_eq!(
        completed_lifecycle_target_state(
            SandboxLifecycleAction::Start,
            SandboxLifecycleState::Stopped
        ),
        None,
    );
    assert_eq!(
        completed_lifecycle_target_state(
            SandboxLifecycleAction::Pause,
            SandboxLifecycleState::Running
        ),
        None,
    );
    assert_eq!(
        completed_lifecycle_target_state(
            SandboxLifecycleAction::Stop,
            SandboxLifecycleState::Suspended
        ),
        None,
    );
}

// Copied in `pplx-space-api`'s `public_sandbox_operations` tests; change both together.
fn public_create_request() -> pplx_space_public_api::CreateSandboxRequest {
    let mut env = BTreeMap::new();
    env.insert("A".to_string(), "B".to_string());

    let mut metadata = BTreeMap::new();
    metadata.insert(
        "owner".to_string(),
        PublicSandboxMetadataValue::String("native".to_string()),
    );
    metadata.insert("attempt".to_string(), PublicSandboxMetadataValue::Number(1));
    metadata.insert("debug".to_string(), PublicSandboxMetadataValue::Bool(true));

    pplx_space_public_api::CreateSandboxRequest {
        template: "seed:latest".parse::<TemplateReference>().unwrap(),
        runtime: Some(RuntimeKind::Firecracker),
        name: Some("native-create".to_string()),
        env,
        metadata,
        resources: Some(PublicSandboxResources {
            vcpu: Some(2),
            memory_mib: Some(1024),
            disk_mib: None,
        }),
        network_policy: Some(pplx_space_net_common::NetworkPolicyV1::allow_all()),
        auto_lifecycle: None,
        idle_timeout: None,
        idle_action: None,
    }
}

fn public_update_request() -> PublicUpdateSandboxRequest {
    let mut metadata = BTreeMap::new();
    metadata.insert(
        "owner".to_string(),
        PublicSandboxMetadataValue::String("updated".to_string()),
    );

    PublicUpdateSandboxRequest {
        metadata: Some(metadata),
        resources: Some(PublicSandboxResources {
            vcpu: Some(4),
            memory_mib: Some(2048),
            disk_mib: None,
        }),
        network_policy: Some(PublicSandboxNetworkPolicyPatch::Set {
            policy: pplx_space_net_common::NetworkPolicyV1::deny_all(),
        }),
        auto_lifecycle: None,
    }
}

// Copied in `pplx-space-api`'s `public_sandbox_operations` tests; change both together.
fn admitted_pool_claim() -> CreateSandboxPoolClaim {
    CreateSandboxPoolClaim {
        claim_id: Uuid::now_v7(),
        pool_slot_id: Uuid::now_v7(),
    }
}

#[test]
fn create_operation_payload_pool_claim_is_optional_on_the_wire() {
    // Without a claim the payload is byte-identical to today's: no key.
    let cold = CreateSandboxOperationPayload {
        sandbox_id: PublicSandboxId::new(),
        request: public_create_request(),
        node_pool: None,
        federated_create: None,
        pool_claim: None,
        metric_client_id: None,
        requested_by_user_id: None,
    };
    let value = serde_json::to_value(&cold).unwrap();
    assert!(
        value.get("pool_claim").is_none(),
        "a payload without a claim must omit pool_claim: {value}"
    );

    // Payloads written before the field existed still parse, as cold creates.
    let mut old = value.clone();
    old.as_object_mut().unwrap().remove("pool_claim");
    let parsed: CreateSandboxOperationPayload = serde_json::from_value(old).unwrap();
    assert_eq!(parsed.pool_claim, None);

    // A claim round-trips exactly.
    let claim = admitted_pool_claim();
    let admitted = CreateSandboxOperationPayload {
        pool_claim: Some(claim),
        ..cold
    };
    let admitted_value = serde_json::to_value(&admitted).unwrap();
    assert_eq!(
        admitted_value["pool_claim"],
        serde_json::json!({
            "claim_id": claim.claim_id,
            "pool_slot_id": claim.pool_slot_id,
        })
    );
    let parsed: CreateSandboxOperationPayload = serde_json::from_value(admitted_value).unwrap();
    assert_eq!(parsed.pool_claim, Some(claim));

    // The claim object itself is closed, like the payload.
    let mut extended = serde_json::to_value(&admitted).unwrap();
    extended["pool_claim"]["unexpected"] = serde_json::json!(true);
    serde_json::from_value::<CreateSandboxOperationPayload>(extended).unwrap_err();
}

#[test]
fn pool_slot_release_wait_is_workflow_progress() {
    let op = claimed_create_operation();
    let err = ControllerError::service_unavailable("slot still held")
        .with_retry_after_header(std::time::Duration::from_secs(15))
        .with_retry_after_cause(ControllerRetryAfterCause::PoolSlotRelease);
    let result = controller_error_result(&op, err);
    assert_eq!(result.state, OperationState::Queued);
    assert_eq!(
        result.requeue_reason,
        PublicOperationRequeueReason::WorkflowProgress,
        "waiting for the pool to release a slot must not spend the retry budget"
    );
    assert_eq!(result.retry_after, Some(std::time::Duration::from_secs(15)));
}
