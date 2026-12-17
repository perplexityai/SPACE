use super::{
    NetGatewayInstall, NetGatewayLaunchConfig, NetGatewayRouteIdentityPushError,
    NetGatewayRouteIdentityPushOutcome, NetGatewayRouteVerificationKeyPushError,
    NetGatewayRouteVerificationKeyPushOutcome, Operation, Outcome, RefreshAbandonReason,
    bounded_network_policy_read, classify_route_identity_push,
    classify_route_verification_key_response, finish_route_identity_push,
    finish_route_verification_key_push, net_gateway_client_span, net_gateway_install_from_state,
    netgtw_launch_args, network_policy_refresh_error_to_status, push_route_identity,
    record_route_security_push_span, require_local_authority_peer,
    validate_route_verification_profile,
};
use crate::db::PolicyAuthority;
use crate::state::SandboxState;
use pplx_space_host_layout::identities::user_names;
use pplx_space_uds_peer_auth::{LocalRole, UdsPeerPrincipal};

// `authority=local` pins a node-local, cluster-immune policy (network or
// auto-lifecycle), so only an on-node operator may set it. The forwarding
// service principals (`space-nodeapi`, `space-nodectl`) — the reach any
// node-api-allowlisted ServiceAccount has into these RPCs — must be refused for
// `Local`, while `Cluster` is always allowed.
#[test]
fn require_local_authority_peer_gates_local_to_on_node_operators() {
    let operators = [
        UdsPeerPrincipal::Root,
        UdsPeerPrincipal::Role(LocalRole::Operator),
        UdsPeerPrincipal::Role(LocalRole::Admin),
    ];
    let refused = [
        UdsPeerPrincipal::Service(user_names::SPACE_NODEAPI),
        UdsPeerPrincipal::Service(user_names::SPACE_NODECTL),
        UdsPeerPrincipal::Role(LocalRole::Observer),
        UdsPeerPrincipal::Other,
    ];

    for principal in operators {
        require_local_authority_peer(principal, PolicyAuthority::Local)
            .expect("on-node operator may set authority=local");
        require_local_authority_peer(principal, PolicyAuthority::Cluster)
            .expect("authority=cluster is always allowed");
    }
    for principal in refused {
        assert_eq!(
            require_local_authority_peer(principal, PolicyAuthority::Local)
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
        require_local_authority_peer(principal, PolicyAuthority::Cluster)
            .expect("authority=cluster is always allowed");
    }
}

// The abandon reason's Display is the single source of truth for the
// log/Status message; pin both strings so a rename can't silently change
// the operator-visible message.
#[test]
fn refresh_abandon_reason_display_is_stable() {
    assert_eq!(
        RefreshAbandonReason::SandboxRowGone.to_string(),
        "refresh abandoned: sandbox row no longer exists"
    );
    assert_eq!(
        RefreshAbandonReason::StateCannotAuthorizeGateway(SandboxState::Deleting.into())
            .to_string(),
        "refresh abandoned: sandbox state deleting cannot have a live net-gateway"
    );
}

#[test]
fn verification_profile_accepts_unknown_or_supported_but_rejects_known_old_gateways() {
    for profile in [None, Some(1), Some(u32::MAX)] {
        validate_route_verification_profile(profile).unwrap();
    }
    assert_eq!(
        validate_route_verification_profile(Some(0))
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
}

#[test]
fn invalid_argument_on_a_route_identity_is_a_producer_bug() {
    for version in [0, 1, u32::MAX] {
        let result = classify_route_identity_push(Ok(version));
        if version == 0 {
            let error = result.unwrap_err();
            assert!(matches!(
                error,
                NetGatewayRouteIdentityPushError::UnsupportedProfile(0)
            ));
            assert_eq!(
                super::route_identity_push_status(error).code(),
                tonic::Code::Unimplemented
            );
        } else {
            assert_eq!(result.unwrap().identity_profile_version(), Some(version));
        }
    }
    for code in [
        tonic::Code::InvalidArgument,
        tonic::Code::Unimplemented,
        tonic::Code::Unavailable,
    ] {
        let error = classify_route_identity_push(Err(NetGatewayRouteIdentityPushError::Rpc(
            tonic::Status::new(code, "route identity rejected"),
        )))
        .unwrap_err();
        assert!(
            matches!(error, NetGatewayRouteIdentityPushError::Rpc(status) if status.code() == code)
        );
    }
}

// Divergence is carried by the outcome, not re-encoded as a gRPC status
// for the reconciler to re-parse; it contributes no identity profile
// version, so the verification-key push probes rather than skips.
#[test]
fn failed_precondition_is_a_divergence_outcome() {
    let outcome = classify_route_identity_push(Err(NetGatewayRouteIdentityPushError::Rpc(
        tonic::Status::failed_precondition("stale route identity generation"),
    )))
    .expect("persistent divergence must not starve verification-key push");
    assert_eq!(outcome, NetGatewayRouteIdentityPushOutcome::Diverged);
    assert_eq!(outcome.identity_profile_version(), None);
}

#[derive(Clone, Default)]
struct SpanFieldCapture {
    fields: std::sync::Arc<std::sync::Mutex<Vec<(String, String)>>>,
    names: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
}

impl SpanFieldCapture {
    fn get(&self, name: &str) -> Option<String> {
        self.fields
            .lock()
            .expect("capture mutex poisoned")
            .iter()
            .find(|(field, _)| field == name)
            .map(|(_, value)| value.clone())
    }

    fn contains_span(&self, name: &str) -> bool {
        self.names
            .lock()
            .expect("capture mutex poisoned")
            .iter()
            .any(|span_name| span_name == name)
    }
}

impl<S> tracing_subscriber::Layer<S> for SpanFieldCapture
where
    S: tracing::Subscriber,
{
    fn on_new_span(
        &self,
        attributes: &tracing::span::Attributes<'_>,
        _id: &tracing::span::Id,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        self.names
            .lock()
            .expect("capture mutex poisoned")
            .push(attributes.metadata().name().to_string());
    }

    fn on_record(
        &self,
        _id: &tracing::span::Id,
        values: &tracing::span::Record<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut visitor = SpanFieldGrabber::default();
        values.record(&mut visitor);
        self.fields
            .lock()
            .expect("capture mutex poisoned")
            .extend(visitor.fields);
    }
}

#[derive(Default)]
struct SpanFieldGrabber {
    fields: Vec<(String, String)>,
}

impl tracing::field::Visit for SpanFieldGrabber {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.fields
            .push((field.name().to_string(), value.to_string()));
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.fields
            .push((field.name().to_string(), format!("{value:?}")));
    }
}

fn captured_route_security_push_span(
    operation: Operation,
    outcome: Outcome,
    failure: Option<&str>,
) -> SpanFieldCapture {
    use tracing_subscriber::layer::SubscriberExt as _;

    let capture = SpanFieldCapture::default();
    let subscriber = tracing_subscriber::registry().with(capture.clone());
    tracing::subscriber::with_default(subscriber, || {
        let span = net_gateway_client_span("SetRouteVerificationKeys", "sandbox-id");
        record_route_security_push_span(&span, operation, outcome, failure);
    });
    capture
}

/// A gateway launched before route security answers its pushes UNIMPLEMENTED,
/// or reports an older identity profile, until it is cycled. Both pushes answer
/// that with UNIMPLEMENTED, which the reconcile completes on; any other failure
/// stays INTERNAL, which it retries.
#[test]
fn a_gateway_older_than_route_security_answers_unimplemented() {
    let unimplemented = || tonic::Status::unimplemented("");
    let identity = |push: Result<u32, NetGatewayRouteIdentityPushError>| {
        finish_route_identity_push("sandbox-id", &tracing::Span::none(), push)
            .expect_err("the push failed")
            .code()
    };
    let keys = |error: NetGatewayRouteVerificationKeyPushError| {
        finish_route_verification_key_push(&tracing::Span::none(), Err(error))
            .expect_err("the push failed")
            .code()
    };
    let older_profile = pplx_space_net_gateway_client::IDENTITY_PROFILE_VERSION - 1;

    assert_eq!(
        identity(Err(NetGatewayRouteIdentityPushError::Rpc(unimplemented()))),
        tonic::Code::Unimplemented
    );
    assert_eq!(identity(Ok(older_profile)), tonic::Code::Unimplemented);
    assert_eq!(
        keys(NetGatewayRouteVerificationKeyPushError::Rpc(unimplemented())),
        tonic::Code::Unimplemented
    );
    assert_eq!(
        identity(Err(NetGatewayRouteIdentityPushError::Rpc(
            tonic::Status::unavailable("restarting")
        ))),
        tonic::Code::Internal
    );
    assert_eq!(
        keys(NetGatewayRouteVerificationKeyPushError::Rpc(
            tonic::Status::unavailable("restarting")
        )),
        tonic::Code::Internal
    );
}

// The same recorder serves the identity push, so acknowledged transport
// outcomes must not produce error spans either.
#[test]
fn tolerated_identity_push_outcomes_record_ok_spans() {
    for outcome in [Outcome::Applied, Outcome::Absent, Outcome::Diverged] {
        let capture =
            captured_route_security_push_span(Operation::Identity, outcome, Some("ignored"));
        assert_eq!(
            capture.get("otel.status_code").as_deref(),
            Some("OK"),
            "{outcome} is a tolerated push outcome"
        );
        assert_eq!(
            capture.get("route_security.outcome").as_deref(),
            Some(outcome.as_str())
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn absent_route_identity_does_not_create_a_client_rpc_span() {
    use tracing_subscriber::layer::SubscriberExt as _;

    let capture = SpanFieldCapture::default();
    let subscriber = tracing_subscriber::registry().with(capture.clone());
    let _subscriber_guard = tracing::subscriber::set_default(subscriber);
    let identity = SpaceApiRouteIdentity::default();

    assert_eq!(
        push_route_identity("sandbox-id", &identity)
            .await
            .expect("an identity-free local gateway needs no identity RPC"),
        NetGatewayRouteIdentityPushOutcome::Absent
    );
    assert!(
        !capture.contains_span("net_gateway.route_security_push"),
        "no SetRouteIdentity RPC was attempted"
    );
}

#[test]
fn failed_verification_key_push_records_an_error_span() {
    let error = NetGatewayRouteVerificationKeyPushError::GenerationMismatch {
        expected: 2,
        applied: 1,
    };
    let failure = error.to_string();
    let capture = captured_route_security_push_span(
        Operation::VerificationKeys,
        error.metric_outcome(),
        Some(failure.as_str()),
    );

    assert_eq!(capture.get("otel.status_code").as_deref(), Some("ERROR"));
    assert_eq!(
        capture.get("route_security.outcome").as_deref(),
        Some("failed")
    );
    assert!(
        capture
            .get("otel.status_description")
            .is_some_and(|description| description.contains("generation mismatch")),
        "the span must describe why the push failed"
    );
}

#[test]
fn verification_key_response_requires_matching_generation_and_supported_rpc() {
    let generation = 3_u64.try_into().unwrap();
    for code in [tonic::Code::Unimplemented, tonic::Code::Unavailable] {
        let error = classify_route_verification_key_response(
            Err(tonic::Status::new(code, "gateway failed")),
            generation,
        )
        .unwrap_err();
        assert!(
            matches!(error, NetGatewayRouteVerificationKeyPushError::Rpc(status) if status.code() == code)
        );
    }
    for applied in [2, 3, 4] {
        let result = classify_route_verification_key_response(
            Ok(
                pplx_space_net_gateway_client::proto::SetRouteVerificationKeysResponse {
                    generation: applied,
                    identity_profile_version: 1,
                },
            ),
            generation,
        );
        if applied == 3 {
            assert_eq!(
                result.unwrap(),
                NetGatewayRouteVerificationKeyPushOutcome::Applied
            );
        } else {
            assert!(matches!(
                result,
                Err(NetGatewayRouteVerificationKeyPushError::GenerationMismatch { .. })
            ));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn refresh_waits_for_delayed_readiness_but_bounds_pending_and_hung_requests() {
    use super::super::tests::service_tests::insert_test_sandbox;
    use pplx_space_net_gateway_client::proto::{NetworkState, RefreshNetworkPolicyResponse};
    use pplx_space_sandbox_model::SandboxId;

    use std::time::Duration;

    for (ready_after_secs, request_delay_secs, matching_ref, expect_ready) in [
        (Some(0), 0, true, true),
        (Some(45), 0, true, true),
        (Some(55), 0, true, true),
        (Some(60), 0, true, false),
        (Some(75), 0, true, false),
        (None, 0, true, false),
        (Some(0), 60, true, false),
        (Some(0), 120, true, false),
        (Some(0), 0, false, false),
    ] {
        let conn = crate::db::test_conn();
        let sandbox_id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &sandbox_id, SandboxState::Restoring);
        let db = crate::db::SharedConnection::new(conn);
        let expected_ref = format!(
            "cluster:sandbox:{sandbox_id}:generation:1:sha256:{}",
            "a".repeat(64)
        )
        .parse::<pplx_space_net_common::EffectiveNetworkPolicyRef>()
        .unwrap();
        let started = tokio::time::Instant::now();
        let result = super::refresh_network_policy_with_request(
            &db,
            &sandbox_id,
            Some(&expected_ref),
            "snapshot-restore",
            |request| {
                assert_eq!(request.expected_policy_ref, expected_ref.to_string());
                let ready = ready_after_secs
                    .is_some_and(|seconds| started.elapsed() >= Duration::from_secs(seconds));
                async move {
                    tokio::time::sleep(Duration::from_secs(request_delay_secs)).await;
                    Ok(RefreshNetworkPolicyResponse {
                        state: if ready {
                            NetworkState::Ready
                        } else {
                            NetworkState::PendingPolicy
                        } as i32,
                        // A hydrated policy alone does not satisfy readiness.
                        installed_policy_ref: if matching_ref {
                            request.expected_policy_ref
                        } else {
                            request
                                .expected_policy_ref
                                .replace("generation:1", "generation:2")
                        },
                        // Leaving interception_readiness at its zero default
                        // makes this table double as an old gateway that omits
                        // the field; setting it here drops that coverage.
                        ..Default::default()
                    })
                }
            },
        )
        .await;
        if expect_ready {
            let seconds = ready_after_secs.expect("successful case must become ready");
            result.expect("delayed network readiness must not exhaust the initial retry schedule");
            assert!(started.elapsed() >= Duration::from_secs(seconds));
            assert!(started.elapsed() < Duration::from_secs(60));
            if seconds == 0 {
                assert!(started.elapsed() < Duration::from_secs(1));
            }
        } else {
            let error = result.expect_err("readiness must fail closed by its deadline");
            assert_eq!(
                network_policy_refresh_error_to_status(error).code(),
                tonic::Code::Unavailable
            );
            assert_eq!(started.elapsed(), Duration::from_secs(60));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn refresh_rechecks_deletion_after_rpc_and_honors_a_shorter_caller_deadline() {
    use super::super::tests::service_tests::insert_test_sandbox;
    use pplx_space_net_gateway_client::proto::{NetworkState, RefreshNetworkPolicyResponse};
    use pplx_space_sandbox_model::SandboxId;

    use std::time::Duration;

    for delete_during_rpc in [false, true] {
        let conn = crate::db::test_conn();
        let sandbox_id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &sandbox_id, SandboxState::Restoring);
        let db = crate::db::SharedConnection::new(conn);
        let started = tokio::time::Instant::now();
        let result = tokio::time::timeout(
            super::NETWORK_POLICY_SYNC_REFRESH_TIMEOUT,
            super::refresh_network_policy_with_request(&db, &sandbox_id, None, "test", |_| async {
                if delete_during_rpc {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    crate::db::delete_sandbox(&db.lock().unwrap(), &sandbox_id).unwrap();
                    Ok(RefreshNetworkPolicyResponse {
                        state: NetworkState::Ready as i32,
                        ..Default::default()
                    })
                } else {
                    std::future::pending().await
                }
            }),
        )
        .await;
        if delete_during_rpc {
            assert!(result.unwrap().unwrap_err().is_abandoned());
            assert_eq!(started.elapsed(), Duration::from_secs(1));
        } else {
            assert!(
                result.is_err(),
                "caller deadline must bound connection and RPC waiting"
            );
            assert_eq!(
                started.elapsed(),
                super::NETWORK_POLICY_SYNC_REFRESH_TIMEOUT
            );
        }
    }
}

// A deleted sandbox must not spend retries connecting to its removed gateway.
#[tokio::test(start_paused = true)]
async fn refresh_abandons_schedule_when_sandbox_row_is_gone() {
    let conn = crate::db::test_conn();
    let db = crate::db::SharedConnection::new(conn);

    let started = tokio::time::Instant::now();
    let error = super::refresh_network_policy(
        &db,
        "019f0000-0000-7000-8000-000000000000",
        None,
        "test-abandon",
    )
    .await
    .expect_err("refresh against a missing sandbox row must fail");

    assert!(error.is_abandoned());
    let error = network_policy_refresh_error_to_status(error);
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(
        error.message().contains("abandoned"),
        "error should name the abandon, got: {}",
        error.message()
    );
    // The abandon must land before the first connect attempt: a single
    // failed connect advances (paused) time by its ~10 s budget, and the
    // full schedule by ~2 virtual minutes.
    assert!(
        started.elapsed() < std::time::Duration::from_secs(1),
        "refresh burned the retry schedule instead of abandoning: {:?}",
        started.elapsed()
    );
}

use pplx_space_accounts::NodeId;
use pplx_space_k8s_ids::PodUid;
use pplx_space_sandbox_model::{ExecutionGeneration, RouteGeneration, SpaceApiRouteIdentity};

fn has_flag(args: &[String], flag: &str) -> bool {
    args.iter().any(|arg| arg == flag)
}

fn flag_value<'a>(args: &'a [String], flag: &str) -> Option<&'a str> {
    args.iter()
        .position(|arg| arg == flag)
        .and_then(|position| args.get(position + 1))
        .map(String::as_str)
}

fn test_route_identity() -> SpaceApiRouteIdentity {
    SpaceApiRouteIdentity {
        route_generation: Some(RouteGeneration::new(42).expect("route generation parses")),
        current_node_id: Some(NodeId::new()),
        substrate_kind: Some(pplx_space_node_model::NodeManagedBy::Kubernetes),
        execution_generation: Some(ExecutionGeneration::new(7).expect("generation parses")),
        pod_uid: Some(PodUid::parse("pod-uid-42").expect("pod uid parses")),
        ..Default::default()
    }
}

#[test]
fn launch_args_always_carry_socket_and_sandbox_id() {
    let args = netgtw_launch_args("sbx-1", false, None, &NetGatewayLaunchConfig::default());
    let sandbox_id_pos = args
        .iter()
        .position(|arg| arg == "--sandbox-id")
        .expect("--sandbox-id present");
    assert_eq!(args[sandbox_id_pos + 1], "sbx-1");
    assert!(has_flag(&args, "--socket"));
    assert!(!has_flag(&args, "--tls-interception-mode"));
    assert!(
        !has_flag(&args, "--tcp-domain-authorization-mode"),
        "omitting the retired mode also selects the older gateway's default DNS-attribution path"
    );
}

#[test]
fn no_identity_flag_is_present_only_when_enabled() {
    let pool_args = netgtw_launch_args("sbx-1", true, None, &NetGatewayLaunchConfig::default());
    assert!(has_flag(&pool_args, "--no-identity"));
    assert!(!has_flag(
        &netgtw_launch_args("sbx-1", false, None, &NetGatewayLaunchConfig::default()),
        "--no-identity"
    ));
}

#[test]
fn launch_args_include_route_identity_for_tenant_gateway() {
    let identity = test_route_identity();
    let args = netgtw_launch_args(
        "sbx-1",
        false,
        Some(&identity),
        &NetGatewayLaunchConfig::default(),
    );
    assert_eq!(flag_value(&args, "--route-generation"), Some("42"));
    assert_eq!(
        flag_value(&args, "--current-node-id"),
        identity
            .current_node_id
            .map(|node_id| node_id.to_string())
            .as_deref()
    );
    assert_eq!(flag_value(&args, "--execution-generation"), Some("7"));
    assert_eq!(flag_value(&args, "--pod-uid"), Some("pod-uid-42"));
}

#[test]
fn launch_args_omit_absent_route_identity_fields() {
    let identity = SpaceApiRouteIdentity {
        route_generation: Some(RouteGeneration::new(42).expect("route generation parses")),
        ..Default::default()
    };
    let args = netgtw_launch_args(
        "sbx-1",
        false,
        Some(&identity),
        &NetGatewayLaunchConfig::default(),
    );
    assert_eq!(flag_value(&args, "--route-generation"), Some("42"));
    assert!(!has_flag(&args, "--current-node-id"));
    assert!(!has_flag(&args, "--execution-generation"));
    assert!(!has_flag(&args, "--pod-uid"));
}

#[test]
fn launch_args_do_not_include_route_identity_for_no_identity_gateway() {
    let identity = test_route_identity();
    let args = netgtw_launch_args(
        "sbx-1",
        true,
        Some(&identity),
        &NetGatewayLaunchConfig::default(),
    );
    for flag in [
        "--route-generation",
        "--current-node-id",
        "--execution-generation",
        "--pod-uid",
    ] {
        assert!(!has_flag(&args, flag));
    }
}

/// A converged refresh says whether the gateway checks a pulled policy against
/// the digest in its reference, and only a checked reference is recorded.
#[tokio::test(start_paused = true)]
async fn a_converged_refresh_says_whether_the_gateway_checks_the_policy_digest() {
    use super::super::tests::service_tests::insert_test_sandbox;
    use pplx_space_net_gateway_client::proto::{NetworkState, RefreshNetworkPolicyResponse};
    use pplx_space_sandbox_model::SandboxId;

    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &sandbox_id, SandboxState::Restoring);
    let db = crate::db::SharedConnection::new(conn);
    let expected_ref = format!(
        "cluster:sandbox:{sandbox_id}:generation:1:sha256:{}",
        "a".repeat(64)
    )
    .parse::<pplx_space_net_common::EffectiveNetworkPolicyRef>()
    .unwrap();

    for (verifies_policy_digest, digest, recorded) in [
        (true, super::DigestCheck::Verified, expected_ref.to_string()),
        (false, super::DigestCheck::Unchecked, String::new()),
    ] {
        let converged = super::refresh_network_policy_with_request(
            &db,
            &sandbox_id,
            Some(&expected_ref),
            "start",
            |request| async move {
                Ok(RefreshNetworkPolicyResponse {
                    state: NetworkState::Ready as i32,
                    installed_policy_ref: request.expected_policy_ref,
                    verifies_policy_digest,
                    ..Default::default()
                })
            },
        )
        .await
        .unwrap();

        assert_eq!(converged.digest, digest);
        assert_eq!(
            converged.digest.installed_reference(&expected_ref),
            recorded
        );
    }
}

// A gateway's interception readiness must not gate sandbox startup.
#[tokio::test(start_paused = true)]
async fn unavailable_interception_dependencies_still_converge_the_start_gate() {
    use super::super::tests::service_tests::insert_test_sandbox;
    use pplx_space_net_gateway_client::proto::{
        InterceptionReadiness, NetworkState, RefreshNetworkPolicyResponse,
    };
    use pplx_space_sandbox_model::SandboxId;

    use std::time::Duration;

    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &sandbox_id, SandboxState::Restoring);
    let db = crate::db::SharedConnection::new(conn);
    let expected_ref = format!(
        "cluster:sandbox:{sandbox_id}:generation:1:sha256:{}",
        "a".repeat(64)
    )
    .parse::<pplx_space_net_common::EffectiveNetworkPolicyRef>()
    .unwrap();

    let counters = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    let started = tokio::time::Instant::now();
    let result = super::refresh_network_policy_with_request(
        &db,
        &sandbox_id,
        Some(&expected_ref),
        "start",
        |request| async move {
            Ok(RefreshNetworkPolicyResponse {
                state: NetworkState::Ready as i32,
                installed_policy_ref: request.expected_policy_ref,
                interception_readiness: InterceptionReadiness::DependenciesNotReady as i32,
                ..Default::default()
            })
        },
    )
    .await;

    let readiness = result
        .expect("unavailable interception dependencies must not fail the start gate")
        .interception_readiness;
    assert_eq!(readiness, InterceptionReadiness::DependenciesNotReady);
    // Not merely "eventually Ok": a gate that retried the refresh would still
    // converge, and would still have held the sandbox past its deadline.
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "converging must not spend the readiness retry schedule"
    );
    assert!(
        counters
            .finish()
            .contains(&pplx_space_metrics_emit::test_capture::CapturedCounter {
                name: "reconcile.network_policy.interception_not_ready".to_string(),
                value: 1,
                tags: vec!["reason:start".to_string()],
            }),
        "denied egress is invisible unless this fires"
    );
}

// The delayed re-check speaks only for the gateway it asked, and only while
// that gateway's sandbox is not tearing it down; a gateway that cannot answer
// otherwise is reported rather than taken as ready.
#[tokio::test(start_paused = true)]
async fn interception_recheck_answers_for_the_registered_gateway_only() {
    use super::super::tests::service_tests::insert_test_sandbox;
    use super::InterceptionRecheck;
    use pplx_space_net_gateway_client::proto::{GetNetworkStateResponse, InterceptionReadiness};
    use pplx_space_sandbox_model::SandboxId;

    #[derive(Clone, Copy, Debug)]
    enum During {
        Nothing,
        ReplaceGateway,
        Stop,
    }
    #[derive(Clone, Copy, Debug)]
    enum Answer {
        Readiness(InterceptionReadiness),
        Error,
        Hang,
    }
    const UID: u32 = 10_000;
    const GATEWAY: u32 = 4_242;
    let failed = |error: &str| InterceptionRecheck::Failed(error.to_owned());
    let cases = [
        (
            SandboxState::Started,
            During::Nothing,
            Answer::Readiness(InterceptionReadiness::Ready),
            InterceptionRecheck::Ready,
        ),
        (
            SandboxState::Started,
            During::Nothing,
            Answer::Readiness(InterceptionReadiness::DependenciesNotReady),
            InterceptionRecheck::NotReady(InterceptionReadiness::DependenciesNotReady),
        ),
        (
            SandboxState::Started,
            During::Nothing,
            Answer::Error,
            failed("unavailable"),
        ),
        (
            SandboxState::Started,
            During::Nothing,
            Answer::Hang,
            failed("timed out"),
        ),
        (
            SandboxState::Started,
            During::ReplaceGateway,
            Answer::Readiness(InterceptionReadiness::DependenciesNotReady),
            InterceptionRecheck::GatewayGone,
        ),
        (
            SandboxState::Started,
            During::Stop,
            Answer::Error,
            InterceptionRecheck::GatewayGone,
        ),
        (
            SandboxState::Suspending,
            During::Nothing,
            Answer::Error,
            InterceptionRecheck::GatewayGone,
        ),
    ];
    for (state, during, answer, expected) in cases {
        let conn = crate::db::test_conn();
        let sandbox_id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &sandbox_id, state);
        crate::db::update_netgtw_pid(&conn, &sandbox_id, UID, GATEWAY).unwrap();
        let db = crate::db::SharedConnection::new(conn);

        let recheck = super::recheck_interception_readiness(&db, &sandbox_id, GATEWAY, || async {
            {
                let conn = db.lock().unwrap();
                match during {
                    During::Nothing => {}
                    During::ReplaceGateway => {
                        crate::db::update_netgtw_pid(&conn, &sandbox_id, UID, GATEWAY + 1).unwrap();
                    }
                    During::Stop => {
                        assert_eq!(
                            crate::db::update_state_from_states(
                                &conn,
                                &sandbox_id,
                                crate::db::StateSet::of(&[state]),
                                SandboxState::Stopping,
                            )
                            .unwrap(),
                            crate::db::StateWriteOutcome::Applied { from: state.into() }
                        );
                    }
                }
            }
            match answer {
                Answer::Readiness(readiness) => Ok(GetNetworkStateResponse {
                    interception_readiness: readiness as i32,
                    ..Default::default()
                }),
                Answer::Error => Err("unavailable".to_owned()),
                Answer::Hang => std::future::pending().await,
            }
        })
        .await;

        assert_eq!(recheck, expected, "{state:?}, {during:?}, {answer:?}");
    }
}

#[test]
fn unsupported_apply_decision_maps_to_its_wire_value() {
    assert_eq!(
        super::apply_decision_to_proto(
            pplx_space_state_reconciliation::ApplyDecisionKind::Unsupported
        ),
        pplx_space_net_common::proto::NetworkPolicyApplyDecision::Unsupported as i32
    );
}

#[tokio::test(start_paused = true)]
async fn a_gateway_that_never_answers_the_policy_read_times_out() {
    let read = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        bounded_network_policy_read(std::future::pending()),
    )
    .await
    .expect("the read is bounded");
    assert!(matches!(read, Err(status) if status.code() == tonic::Code::DeadlineExceeded));
}

#[test]
fn a_gateway_reads_as_installing_for_a_minute_and_ready_only_when_ready() {
    use pplx_space_net_gateway_client::proto::{GetNetworkStateResponse, NetworkState};
    let now_ms: u64 = 1_000_000_000;
    let install = |mode: NetworkState, transitioned_ms_ago: i64| {
        net_gateway_install_from_state(
            &GetNetworkStateResponse {
                state: mode as i32,
                last_transition_unix_ms: now_ms.saturating_add_signed(-transitioned_ms_ago),
                ..GetNetworkStateResponse::default()
            },
            now_ms,
        )
    };
    assert_eq!(
        install(NetworkState::PendingPolicy, 1_000),
        NetGatewayInstall::Installing
    );
    assert_eq!(
        install(NetworkState::PendingPolicy, 59_999),
        NetGatewayInstall::Installing
    );
    // Long past the gateway's own install deadline: a dropped refresh, not
    // an install, so the reconcile refreshes it.
    assert_eq!(
        install(NetworkState::PendingPolicy, 60_000),
        NetGatewayInstall::Other
    );
    assert_eq!(
        install(NetworkState::PendingPolicy, -1_000),
        NetGatewayInstall::Other
    );
    assert_eq!(
        install(NetworkState::Ready, 1_000),
        NetGatewayInstall::Ready
    );
    for unsettled in [NetworkState::PolicyError, NetworkState::Unspecified] {
        assert_eq!(install(unsettled, 1_000), NetGatewayInstall::Other);
    }
}
