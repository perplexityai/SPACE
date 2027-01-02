//! The cycle's socket handover and its fallback, against an in-process
//! node-manager.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use super::*;
use crate::node_manager_transport::fake::FakeNodeManager;
use crate::service::SandboxManagerServiceOptions;
use crate::service::tests::service_tests::insert_test_sandbox_with_runtime;
use crate::state::SandboxState;
use pplx_space_node_mgr_client::proto::{LaunchRequest, LaunchResponse, StopProcessResponse};
use pplx_space_sandbox_model::SandboxId;

/// The pid `insert_test_sandbox_with_runtime` records for the gateway.
const OLD_PID: u32 = 10_002;
const NEW_PID: u32 = 40_004;

/// How the node answers the cycle's handover launch.
type ReplaceAnswer = fn() -> Result<LaunchResponse, Status>;

#[tokio::test]
async fn a_handover_that_is_not_taken_stops_and_relaunches_the_gateway() {
    // An older supervisor refuses a gateway without launch evidence, a
    // handover can fail after the old gateway stopped, and an older node
    // returns the live gateway. Each still cycles it. `stopped` is
    // StopProcess's answer: false when the old gateway is already gone.
    let cases: [(&str, ReplaceAnswer, bool, _); 3] = [
        (
            "unrecorded",
            || {
                Err(Status::failed_precondition(
                    "gateway has no valid launch evidence; cycle the gateway",
                ))
            },
            true,
            NetGatewayKillOutcome::Sigterm,
        ),
        (
            "failed after stopping",
            || Err(Status::internal("launch net-gateway replacement")),
            false,
            NetGatewayKillOutcome::OldProcessAlreadyGone,
        ),
        (
            "old node",
            || {
                Ok(LaunchResponse {
                    pid: OLD_PID,
                    inherited_gateway_sockets: 0,
                })
            },
            true,
            NetGatewayKillOutcome::Sigterm,
        ),
    ];
    for (case, replace, stopped, outcome) in cases {
        let launches = Arc::new(Mutex::new(Vec::new()));
        let stops = Arc::new(Mutex::new(Vec::new()));
        let node_manager = FakeNodeManager::default()
            .unary("Launch", {
                let launches = Arc::clone(&launches);
                move |request: LaunchRequest| {
                    launches.lock().unwrap().push(request.replace_gateway_pid);
                    match request.replace_gateway_pid {
                        Some(_) => replace(),
                        None => Ok(LaunchResponse {
                            pid: NEW_PID,
                            inherited_gateway_sockets: 0,
                        }),
                    }
                }
            })
            .unary("StopProcess", {
                let stops = Arc::clone(&stops);
                move |request: StopProcessRequest| {
                    stops.lock().unwrap().push((request.pid, request.signal));
                    Ok(StopProcessResponse { success: stopped })
                }
            })
            .serve();
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox_with_runtime(&conn, &id, SandboxState::Started);
        let service = SandboxManagerService::new_with_options(
            conn,
            SandboxManagerServiceOptions {
                node_manager: node_manager.connector(),
                ..SandboxManagerServiceOptions::for_test()
            },
        );
        let sandbox = service.lookup_sandbox(&id).unwrap();
        let uid = sandbox.uid.unwrap();
        service
            .watchdog
            .add_sandbox(crate::watchdog::SidecarInfo {
                template: sandbox.template.clone(),
                guest_image: Default::default(),
                node_execution_id: sandbox.node_execution_id,
                sandbox_id: id.clone(),
                created_at: None,
                uid: Some(uid),
                runtime_pid: None,
                spaced_host_pid: sandbox.spaced_host_pid,
                netgtw_pid: Some(OLD_PID),
                vsock_uds_path: None,
                process_env: BTreeMap::new(),
                network_tx_bytes: 0,
                network_rx_bytes: 0,
            })
            .await;

        let cycled = service
            .replace_or_relaunch_netgtw(&sandbox, uid, OLD_PID, true)
            .await;

        assert_eq!(cycled, Ok((NEW_PID, 0, outcome)), "{case}");
        assert_eq!(
            *launches.lock().unwrap(),
            [Some(OLD_PID), None],
            "{case}: the handover names the old gateway, the relaunch does not"
        );
        assert_eq!(
            *stops.lock().unwrap(),
            [(Some(OLD_PID), libc::SIGTERM as u32)],
            "{case}"
        );
        assert_eq!(
            service.lookup_sandbox(&id).unwrap().netgtw_pid,
            Some(NEW_PID),
            "{case}"
        );
    }
}

#[tokio::test]
async fn an_invalid_reserved_dns_list_refuses_to_cycle_without_stopping_the_live_gateway() {
    for hand_over_sockets in [true, false] {
        let launches = Arc::new(Mutex::new(Vec::new()));
        let stops = Arc::new(Mutex::new(Vec::new()));
        let node_manager = FakeNodeManager::default()
            .unary("Launch", {
                let launches = Arc::clone(&launches);
                move |request: LaunchRequest| {
                    launches.lock().unwrap().push(request.replace_gateway_pid);
                    Ok(LaunchResponse {
                        pid: NEW_PID,
                        inherited_gateway_sockets: 0,
                    })
                }
            })
            .unary("StopProcess", {
                let stops = Arc::clone(&stops);
                move |request: StopProcessRequest| {
                    stops.lock().unwrap().push((request.pid, request.signal));
                    Ok(StopProcessResponse { success: true })
                }
            })
            .serve();
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox_with_runtime(&conn, &id, SandboxState::Started);
        let service = SandboxManagerService::new_with_options(
            conn,
            SandboxManagerServiceOptions {
                node_manager: node_manager.connector(),
                ..SandboxManagerServiceOptions::for_test()
            },
        );
        let sandbox = service.lookup_sandbox(&id).unwrap();
        let uid = sandbox.uid.unwrap();
        service
            .watchdog
            .add_sandbox(crate::watchdog::SidecarInfo {
                template: sandbox.template.clone(),
                guest_image: Default::default(),
                node_execution_id: sandbox.node_execution_id,
                sandbox_id: id.clone(),
                created_at: None,
                uid: Some(uid),
                runtime_pid: None,
                spaced_host_pid: sandbox.spaced_host_pid,
                netgtw_pid: Some(OLD_PID),
                vsock_uds_path: None,
                process_env: BTreeMap::new(),
                network_tx_bytes: 0,
                network_rx_bytes: 0,
            })
            .await;

        let error = service
            .replace_or_relaunch_netgtw_with_reserved_dns(
                &sandbox,
                uid,
                OLD_PID,
                hand_over_sockets,
                Err(ReservedDnsUpstreamConfigError::NotUnicode),
            )
            .await
            .expect_err("invalid reserved DNS list must refuse the cycle");

        assert_eq!(
            error,
            NetGatewayCycleError::InvalidReservedDnsUpstreams(
                ReservedDnsUpstreamConfigError::NotUnicode
            ),
            "hand_over_sockets={hand_over_sockets}"
        );
        assert_eq!(
            error.into_status().code(),
            tonic::Code::FailedPrecondition,
            "hand_over_sockets={hand_over_sockets}"
        );
        assert!(
            stops.lock().unwrap().is_empty(),
            "must not stop the live gateway (hand_over_sockets={hand_over_sockets})"
        );
        assert!(
            launches.lock().unwrap().is_empty(),
            "must not launch a replacement (hand_over_sockets={hand_over_sockets})"
        );
        assert_eq!(
            service.lookup_sandbox(&id).unwrap().netgtw_pid,
            Some(OLD_PID),
            "live gateway pid must stay unchanged (hand_over_sockets={hand_over_sockets})"
        );
    }
}

fn policy_ref(hash_digit: char) -> pplx_space_net_common::EffectiveNetworkPolicyRef {
    pplx_space_net_common::EffectiveNetworkPolicyRef::cluster(
        pplx_space_net_common::EffectiveNetworkPolicyRefScope::Sandbox,
        "sandbox-1",
        7,
        hash_digit.to_string().repeat(64),
    )
    .unwrap()
}

/// A Ready gateway skips a refresh for the ref it already holds, so a gateway
/// still holding the refused policy is asked for a ref no policy has, which
/// makes it pull; any other gateway is asked for the refused policy itself.
#[test]
fn a_gateway_holding_the_refused_policy_is_asked_for_a_ref_it_cannot_hold() {
    let refused = policy_ref('a');
    assert!(refetch_ref(&refused, &refused.to_string()).is_no_identity());
    assert_eq!(refetch_ref(&refused, &policy_ref('b').to_string()), refused);
    assert_eq!(refetch_ref(&refused, "unparseable"), refused);
}

/// The reconciler closes a gateway only while nothing changed since it
/// decided: the same gateway process, and the same refused policy.
#[test]
fn a_stale_close_is_abandoned() {
    let refused = policy_ref('a');
    assert!(close_still_applies(
        Some(9),
        Some(9),
        &refused,
        Some(&refused)
    ));
    assert!(
        !close_still_applies(Some(9), Some(10), &refused, Some(&refused)),
        "gateway replaced"
    );
    assert!(
        !close_still_applies(Some(9), Some(9), &refused, Some(&policy_ref('b'))),
        "policy changed"
    );
    assert!(
        !close_still_applies(Some(9), Some(9), &refused, None),
        "policy no longer refused"
    );
}

/// A close is decided from the gateway that answers, which may have replaced
/// the one the caller checked. One that enforces forward rules is not asked to
/// re-fetch, since a later pass delivers to it; one already refused is left
/// alone; any other is asked to fetch the refused policy.
#[test]
fn a_close_leaves_a_gateway_that_enforces_forward_rules_alone() {
    use pplx_space_net_gateway_client::proto::{
        GetStatsResponse, NetworkPolicyErrorKind, NetworkState,
    };
    let refused = policy_ref('a');
    let enforcing = GetStatsResponse {
        supports_egress_forward_rules: true,
        installed_policy_ref: refused.to_string(),
        ..Default::default()
    };
    assert_eq!(
        close_step(&enforcing, &refused),
        Err(GatewayClose::Enforces)
    );
    let mut refused_already = GetStatsResponse::default();
    refused_already.set_network_state(NetworkState::PolicyError);
    refused_already.set_last_network_error_kind(NetworkPolicyErrorKind::LoaderError);
    assert_eq!(
        close_step(&refused_already, &refused),
        Err(GatewayClose::AlreadyClosed)
    );
    let older = GetStatsResponse {
        installed_policy_ref: policy_ref('b').to_string(),
        ..Default::default()
    };
    assert_eq!(close_step(&older, &refused), Ok(refused.clone()));
}

/// The close's refresh tells the gateway to ignore it if it enforces forward
/// rules, since it can reach a gateway that replaced the one checked. A reply
/// from such a gateway says so, and the close leaves it to a later delivery.
#[test]
fn a_close_is_declined_by_a_gateway_that_enforces_forward_rules() {
    use pplx_space_net_gateway_client::proto::{
        NetworkPolicyErrorKind, NetworkState, RefreshNetworkPolicyResponse,
    };
    let request = close_request(&policy_ref('a'));
    assert!(request.unless_enforcing_egress_forward_rules);
    assert_eq!(request.expected_policy_ref, policy_ref('a').to_string());

    let declined = RefreshNetworkPolicyResponse {
        supports_egress_forward_rules: true,
        ..Default::default()
    };
    assert_eq!(close_outcome(&declined), GatewayClose::Enforces);
    let mut refused = RefreshNetworkPolicyResponse::default();
    refused.set_state(NetworkState::PolicyError);
    refused.set_last_error_kind(NetworkPolicyErrorKind::LoaderError);
    assert_eq!(close_outcome(&refused), GatewayClose::Closed);
    let mut ready = RefreshNetworkPolicyResponse::default();
    ready.set_state(NetworkState::Ready);
    assert_eq!(close_outcome(&ready), GatewayClose::Recheck);
}

/// A synchronous caller rolls back on `FAILED_PRECONDITION`. When the close
/// finds a gateway that enforces forward rules, which replaced the one
/// checked, a retry delivers the policy, so that caller gets `UNAVAILABLE`.
#[test]
fn a_synchronous_caller_retries_when_the_close_finds_a_capable_gateway() {
    use crate::gateway_capabilities::FORWARD_RULES_UNSUPPORTED;
    let status = refusal_for_sync_caller(Some(GatewayClose::Enforces));
    assert_eq!(status.code(), tonic::Code::Unavailable);
    for closed in [
        None,
        Some(GatewayClose::Closed),
        Some(GatewayClose::AlreadyClosed),
        Some(GatewayClose::Recheck),
    ] {
        let status = refusal_for_sync_caller(closed);
        assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{closed:?}");
        assert_eq!(status.message(), FORWARD_RULES_UNSUPPORTED);
    }
}
