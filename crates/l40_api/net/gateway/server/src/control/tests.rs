// Both existing readiness replies use these tags. A peer that only understands
// this pre-TLS contract must still distinguish ready from pending.
#[derive(Clone, PartialEq, prost::Message)]
struct LegacyReadiness {
    #[prost(int32, tag = "1")]
    state: i32,
    #[prost(string, tag = "2")]
    installed_policy_ref: String,
}

fn root_request<T>(message: T) -> tonic::Request<T> {
    let mut request = tonic::Request::new(message);
    request
        .extensions_mut()
        .insert(pplx_space_uds_peer_auth::PeerIdentity::new(
            0,
            0,
            Some(std::process::id().try_into().unwrap()),
        ));
    request
}

#[tokio::test]
async fn control_rpcs_preserve_readiness_and_report_installed_tls_policy() {
    use super::*;
    use crate::state::PulledNetworkPolicy;
    use pplx_space_net_common::{EffectiveNetworkPolicyRefScope, NetworkPolicyV1, TlsInterception};
    use prost::Message;
    use std::sync::atomic::{AtomicBool, Ordering};

    let policy_ref = EffectiveNetworkPolicyRef::local(
        EffectiveNetworkPolicyRefScope::Sandbox,
        "sandbox-1",
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    )
    .unwrap();
    for mode in [TlsInterception::Off, TlsInterception::On] {
        let ca_ready = Arc::new(AtomicBool::new(false));
        let state = GatewayNetworkState::pending_policy()
            .with_traffic_gate({
                let ca_ready = ca_ready.clone();
                Arc::new(move || ca_ready.load(Ordering::SeqCst))
            })
            .with_readiness_metrics();
        let loader: PolicyLoader = Arc::new({
            let policy_ref = policy_ref.clone();
            move || {
                let policy_ref = policy_ref.clone();
                Box::pin(async move {
                    let mut policy = NetworkPolicyV1::allow_all();
                    policy.tls_interception = mode;
                    Ok(PulledNetworkPolicy {
                        policy,
                        policy_ref,
                        network_credentials: Default::default(),
                    })
                })
            }
        });
        let service = NetGatewayControlService::new(
            Arc::default(),
            state,
            loader,
            GatewayDebugState::default(),
            ServicePortIngressState::default(),
            CancellationToken::new(),
        );
        let reported_mode = service
            .get_stats(root_request(GetStatsRequest {}))
            .await
            .unwrap()
            .into_inner()
            .tls_interception_mode;
        assert_eq!(
            pplx_space_net_common::proto::TlsInterception::try_from(reported_mode).unwrap(),
            pplx_space_net_common::proto::TlsInterception::Off
        );
        let pending = service
            .get_network_state(root_request(GetNetworkStateRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            LegacyReadiness::decode(pending.encode_to_vec().as_slice())
                .unwrap()
                .state,
            2
        );

        for installed in [false, true, false, true] {
            ca_ready.store(installed, Ordering::SeqCst);
            let refreshed = service
                .refresh_network_policy(root_request(RefreshNetworkPolicyRequest {
                    expected_policy_ref: policy_ref.to_string(),
                    reason: "start".to_owned(),
                    unless_enforcing_egress_forward_rules: false,
                }))
                .await
                .unwrap()
                .into_inner();
            let observed = service
                .get_network_state(root_request(GetNetworkStateRequest {}))
                .await
                .unwrap()
                .into_inner();
            let reported_mode = service
                .get_stats(root_request(GetStatsRequest {}))
                .await
                .unwrap()
                .into_inner()
                .tls_interception_mode;
            assert_eq!(
                pplx_space_net_common::proto::TlsInterception::try_from(reported_mode).unwrap(),
                match mode {
                    TlsInterception::Off => pplx_space_net_common::proto::TlsInterception::Off,
                    TlsInterception::On => pplx_space_net_common::proto::TlsInterception::On,
                }
            );
            // An installed policy is Ready on the legacy readiness
            // contract regardless of the CA gate. Old sandbox-managers that only
            // decode `state` must never see a CA outage as a failed boot.
            for bytes in [refreshed.encode_to_vec(), observed.encode_to_vec()] {
                let legacy = LegacyReadiness::decode(bytes.as_slice()).unwrap();
                assert_eq!(legacy.state, 3, "{mode:?}, CA installed={installed}");
                assert_eq!(legacy.installed_policy_ref, policy_ref.to_string());
            }
            assert!(observed.last_error.is_empty());
            // The gate is reported on the side, on every readiness reply.
            let expected_readiness = match (mode, installed) {
                (TlsInterception::Off, _) => crate::proto::InterceptionReadiness::NotRequired,
                (TlsInterception::On, true) => crate::proto::InterceptionReadiness::Ready,
                (TlsInterception::On, false) => {
                    crate::proto::InterceptionReadiness::DependenciesNotReady
                }
            };
            let stats = service
                .get_stats(root_request(GetStatsRequest {}))
                .await
                .unwrap()
                .into_inner();
            for (label, reported) in [
                ("refresh", refreshed.interception_readiness),
                ("get_network_state", observed.interception_readiness),
                ("get_stats", stats.interception_readiness),
            ] {
                assert_eq!(
                    crate::proto::InterceptionReadiness::try_from(reported).unwrap(),
                    expected_readiness,
                    "{label}: {mode:?}, CA installed={installed}"
                );
            }
        }
    }
}

/// A close's refresh is ignored only by a gateway that enforces forward
/// rules, which a later delivery serves instead. This build doesn't enforce
/// them, so it still pulls, and its reply says it doesn't.
#[tokio::test]
async fn only_a_gateway_that_enforces_forward_rules_declines_a_close() {
    use super::*;
    use crate::state::PulledNetworkPolicy;
    use pplx_space_net_common::{EffectiveNetworkPolicyRefScope, NetworkPolicyV1};
    use std::sync::atomic::{AtomicUsize, Ordering};

    assert!(declines_close(true, true));
    assert!(!declines_close(true, false));
    assert!(!declines_close(false, true));

    let enforces = SUPPORTED_CAPABILITIES.contains(&EGRESS_FORWARD_RULES_CAPABILITY);
    let policy_ref = EffectiveNetworkPolicyRef::local(
        EffectiveNetworkPolicyRefScope::Sandbox,
        "sandbox-1",
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    )
    .unwrap();
    let pulls = Arc::new(AtomicUsize::new(0));
    let loader: PolicyLoader = Arc::new({
        let policy_ref = policy_ref.clone();
        let pulls = pulls.clone();
        move || {
            pulls.fetch_add(1, Ordering::SeqCst);
            let policy_ref = policy_ref.clone();
            Box::pin(async move {
                Ok(PulledNetworkPolicy {
                    policy: NetworkPolicyV1::allow_all(),
                    policy_ref,
                    network_credentials: Default::default(),
                })
            })
        }
    });
    let service = NetGatewayControlService::new(
        Arc::default(),
        GatewayNetworkState::pending_policy(),
        loader,
        GatewayDebugState::default(),
        ServicePortIngressState::default(),
        CancellationToken::new(),
    );
    let reply = service
        .refresh_network_policy(root_request(RefreshNetworkPolicyRequest {
            expected_policy_ref: policy_ref.to_string(),
            reason: "reconcile".to_owned(),
            unless_enforcing_egress_forward_rules: true,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(pulls.load(Ordering::SeqCst), usize::from(!enforces));
    assert_eq!(reply.supports_egress_forward_rules, enforces);
}

/// A refresh answer and a policy read say the gateway checks a pulled policy
/// against the digest in its ref, so Sandbox Manager can tell it from a
/// gateway that doesn't.
#[tokio::test]
async fn refresh_answers_and_policy_reads_say_the_gateway_checks_the_policy_digest() {
    use super::*;
    use crate::state::PulledNetworkPolicy;
    use pplx_space_net_common::{EffectiveNetworkPolicyRefScope, NetworkPolicyV1};

    let policy_ref = EffectiveNetworkPolicyRef::local(
        EffectiveNetworkPolicyRefScope::Sandbox,
        "sandbox-1",
        "a".repeat(64),
    )
    .unwrap();
    let loader: PolicyLoader = Arc::new({
        let policy_ref = policy_ref.clone();
        move || {
            let policy_ref = policy_ref.clone();
            Box::pin(async move {
                Ok(PulledNetworkPolicy {
                    policy: NetworkPolicyV1::allow_all(),
                    policy_ref,
                    network_credentials: Default::default(),
                })
            })
        }
    });
    let service = NetGatewayControlService::new(
        Arc::default(),
        GatewayNetworkState::pending_policy(),
        loader,
        GatewayDebugState::default(),
        ServicePortIngressState::default(),
        CancellationToken::new(),
    );
    let refreshed = service
        .refresh_network_policy(root_request(RefreshNetworkPolicyRequest {
            expected_policy_ref: policy_ref.to_string(),
            reason: "reconcile".to_owned(),
            unless_enforcing_egress_forward_rules: false,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(refreshed.verifies_policy_digest);
    let reply = service
        .get_network_policy(root_request(GetNetworkPolicyRequest {}))
        .await
        .unwrap()
        .into_inner();
    assert!(reply.verifies_policy_digest);
}

/// A policy read reports the gateway's state from the same snapshot as the
/// policy. During a reload the gateway still shows the policy it holds, and
/// the reply says it is pending, so a caller can't take that policy as in
/// force.
#[tokio::test]
async fn a_policy_read_reports_the_state_of_the_same_snapshot() {
    use super::*;
    use crate::proto::NetworkState as ProtoNetworkState;
    use crate::state::PulledNetworkPolicy;
    use pplx_space_net_common::{EffectiveNetworkPolicyRefScope, NetworkPolicyV1};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let policy_ref = |digest: char| {
        EffectiveNetworkPolicyRef::local(
            EffectiveNetworkPolicyRefScope::Sandbox,
            "sandbox-1",
            digest.to_string().repeat(64),
        )
        .unwrap()
    };
    let (first, second) = (policy_ref('a'), policy_ref('b'));
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let pulls = Arc::new(AtomicUsize::new(0));
    let loader: PolicyLoader = Arc::new({
        let (first, second) = (first.clone(), second.clone());
        let (started, release) = (started.clone(), release.clone());
        move || {
            let reload = pulls.fetch_add(1, Ordering::SeqCst) > 0;
            let policy_ref = if reload {
                second.clone()
            } else {
                first.clone()
            };
            let (started, release) = (started.clone(), release.clone());
            Box::pin(async move {
                if reload {
                    started.notify_one();
                    release.notified().await;
                }
                Ok(PulledNetworkPolicy {
                    policy: NetworkPolicyV1::allow_all(),
                    policy_ref,
                    network_credentials: Default::default(),
                })
            })
        }
    });
    let service = NetGatewayControlService::new(
        Arc::default(),
        GatewayNetworkState::pending_policy(),
        loader,
        GatewayDebugState::default(),
        ServicePortIngressState::default(),
        CancellationToken::new(),
    );
    let refresh = |expected: &EffectiveNetworkPolicyRef| {
        service.refresh_network_policy(root_request(RefreshNetworkPolicyRequest {
            expected_policy_ref: expected.to_string(),
            reason: "reconcile".to_owned(),
            unless_enforcing_egress_forward_rules: false,
        }))
    };
    let read = || async {
        service
            .get_network_policy(root_request(GetNetworkPolicyRequest {}))
            .await
            .unwrap()
            .into_inner()
    };
    refresh(&first).await.unwrap();
    let installed = read().await;
    assert_eq!(installed.state, ProtoNetworkState::Ready as i32);
    assert_eq!(installed.installed_policy_ref, first.to_string());

    let (reloaded, during) = tokio::join!(refresh(&second), async {
        started.notified().await;
        let during = read().await;
        release.notify_one();
        during
    });
    reloaded.unwrap();
    assert!(during.policy.is_some());
    assert_eq!(during.installed_policy_ref, first.to_string());
    assert_eq!(during.state, ProtoNetworkState::PendingPolicy as i32);
    let after = read().await;
    assert_eq!(after.state, ProtoNetworkState::Ready as i32);
    assert_eq!(after.installed_policy_ref, second.to_string());
}
