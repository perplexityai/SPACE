use super::*;
use crate::metrics::sandbox::worker::{
    NetGatewayRouteSecurityPushOperation as Operation,
    NetGatewayRouteSecurityPushOutcome as Outcome, net_gateway_route_security_push,
};
use pplx_space_events::{
    SandboxEventDetails, SandboxEventSource, SandboxEventType, emit_sandbox_event,
};
use pplx_space_net_common::{
    EffectiveNetworkPolicyRef, NetworkPolicy, effective_network_policy_refs_match,
};
use pplx_space_sandbox_metrics::gateway_readiness::{
    self as readiness_metrics, Outcome as ReadinessOutcome,
};
use pplx_space_sandbox_model::SpaceApiRouteIdentity;

mod known_egress;
pub(crate) use known_egress::{
    NetGatewayLaunchConfig, log_known_egress_configuration, net_gateway_launch_config,
};
mod reserved_dns_upstream;
pub(crate) use reserved_dns_upstream::{
    ReservedDnsUpstreamConfigError, log_reserved_dns_upstream_configuration, reserved_dns_upstreams,
};

#[derive(Debug, thiserror::Error)]
pub(super) enum NetworkPolicyRefreshError {
    #[error(transparent)]
    DatabaseMutexPoisoned(#[from] crate::node_state_sync::DatabaseMutexPoisoned),
    #[error("failed to refresh network policy: {0}")]
    Abandoned(RefreshAbandonReason),
    #[error("failed to refresh network policy: network-readiness deadline exceeded: {0}")]
    Retryable(#[source] NetworkPolicyRefreshAttemptError),
}

impl NetworkPolicyRefreshError {
    pub(super) fn is_abandoned(&self) -> bool {
        matches!(self, Self::Abandoned(_))
    }

    fn event_detail(&self) -> String {
        match self {
            Self::DatabaseMutexPoisoned(error) => error.to_string(),
            Self::Abandoned(reason) => reason.to_string(),
            Self::Retryable(error) => error.to_string(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(super) enum NetworkPolicyRefreshAttemptError {
    #[error(
        "RefreshNetworkPolicy returned state={state} installed_policy_ref={installed_policy_ref} expected_policy_ref={expected_policy_ref} last_error_kind={last_error_kind} last_error={last_error}"
    )]
    NotConverged {
        state: pplx_space_net_gateway_client::proto::NetworkState,
        installed_policy_ref: String,
        expected_policy_ref: String,
        last_error_kind: pplx_space_net_gateway_client::proto::NetworkPolicyErrorKind,
        last_error: String,
    },
    #[error("RefreshNetworkPolicy failed: {0}")]
    Rpc(#[source] Status),
    #[error("netgtw connect failed: {0}")]
    Connect(#[source] pplx_space_net_gateway_client::ConnectError),
    #[error("netgtw unavailable")]
    Unavailable,
}

pub(super) fn network_policy_refresh_error_to_status(error: NetworkPolicyRefreshError) -> Status {
    let code = match &error {
        NetworkPolicyRefreshError::DatabaseMutexPoisoned(_) => tonic::Code::Internal,
        NetworkPolicyRefreshError::Abandoned(_) => tonic::Code::FailedPrecondition,
        NetworkPolicyRefreshError::Retryable(_) => tonic::Code::Unavailable,
    };
    Status::new(code, error.to_string())
}

/// Build process arguments from already-resolved manager configuration.
pub(crate) fn netgtw_launch_args(
    sandbox_id: &str,
    no_identity: bool,
    route_identity: Option<&SpaceApiRouteIdentity>,
    config: &NetGatewayLaunchConfig,
) -> Vec<String> {
    let netgtw_socket = format!("{RUN_DIR}/{sandbox_id}/netgtw-control.sock");
    let mut args = vec![
        "--socket".to_string(),
        netgtw_socket,
        "--sandbox-id".to_string(),
        sandbox_id.to_string(),
    ];
    if no_identity {
        args.push("--no-identity".to_string());
    }
    if !no_identity {
        append_route_identity_launch_args(&mut args, route_identity);
    }
    for domain in &config.known_egress_domains {
        args.push("--known-egress-domain".to_string());
        args.push(domain.to_string());
    }
    // Only when configured: a gateway binary older than this flag rejects it.
    for upstream in config
        .reserved_dns_upstreams
        .iter()
        .flat_map(|upstreams| upstreams.servers())
    {
        args.push("--reserved-dns-upstream".to_string());
        args.push(upstream.to_string());
    }
    args
}

fn append_route_identity_launch_args(
    args: &mut Vec<String>,
    route_identity: Option<&SpaceApiRouteIdentity>,
) {
    let Some(route_identity) = route_identity else {
        return;
    };
    if let Some(route_generation) = route_identity.route_generation {
        args.push("--route-generation".to_string());
        args.push(route_generation.get().to_string());
    }
    if let Some(current_node_id) = route_identity.current_node_id {
        args.push("--current-node-id".to_string());
        args.push(current_node_id.to_string());
    }
    let substrate_kind = route_identity.effective_substrate_kind();
    if let Some(substrate_kind) = substrate_kind {
        args.push("--substrate-kind".to_string());
        args.push(substrate_kind.to_string());
    }
    if let Some(execution_generation) = route_identity.execution_generation {
        args.push("--execution-generation".to_string());
        args.push(execution_generation.get().to_string());
    }
    if let Some(pod_uid) = route_identity.pod_uid.as_ref() {
        args.push("--pod-uid".to_string());
        args.push(pod_uid.to_string());
    }
    if let Some(activation_attempt_id) = route_identity.activation_attempt_id {
        args.push("--activation-attempt-id".to_string());
        args.push(activation_attempt_id.to_string());
    }
}

pub(super) async fn launch_net_gateway_via_node(
    node_client: &mut NodeManagerGrpcClient,
    execution_fence: pplx_space_node_mgr_client::execution_fence::ExecutionFence,
    sandbox_id: &str,
    uid: u32,
    no_identity: bool,
    route_identity: Option<&SpaceApiRouteIdentity>,
    config: &NetGatewayLaunchConfig,
) -> Result<pplx_space_node_mgr_client::proto::LaunchResponse, Status> {
    let args = netgtw_launch_args(sandbox_id, no_identity, route_identity, config);
    let process_uid = super::gateway_identity::launch_uid(uid)?;
    let span = tracing::info_span!("sbxmgr.start.node.launch_net_gateway", sandbox_id);
    let mut env = crate::sidecar_env::net_gateway_env()
        .map_err(|error| Status::failed_precondition(error.to_string()))?;
    // The gateway's startup links to this launch; see its `startup_span`.
    if let Some(traceparent) =
        pplx_space_observability::trace_propagation::traceparent_for_span(&span)
    {
        env.insert(
            crate::sidecar_env::LAUNCH_TRACEPARENT_ENV.to_string(),
            traceparent,
        );
    }
    node_client
        .launch(LaunchRequest {
            execution_fence: Some(execution_fence.into()),
            sandbox_id: sandbox_id.to_string(),
            program: pplx_space_host_layout::paths::NET_GATEWAY_SVC_BIN.to_string(),
            args,
            uid: process_uid,
            gid: process_uid,
            env,
            replace_gateway_pid: None,
        })
        .instrument(span)
        .await
        .map(Response::into_inner)
        .map_err(|e| Status::internal(format!("net-gateway launch failed: {e}")))
}

/// Await a net-gateway launch and persist the resulting PID registration
/// before returning.
///
/// The gateway process begins pulling its network policy from host-control
/// the moment it starts, and host-control authorizes that caller by matching
/// the peer (pid, uid) against the registration this writes. Launch flows run
/// the gateway launch concurrently with slower work (the Firecracker jailer
/// launch, rootfs prepare), so the registration must become visible as soon
/// as the gateway arm completes — persisting it after the join leaves the
/// gateway racing its own authorization for the entire duration of the
/// slower sibling. Callers must wrap the gateway launch future in this
/// helper instead of writing the PID after the join.
///
/// A registration-write failure is returned as the gateway arm's error, so
/// call sites handle it exactly like a gateway launch failure (cleanup and
/// mark-failed). There is no await point between the launch resolving and
/// the write, so task cancellation cannot observe a launched-but-unregistered
/// gateway from this helper.
pub(super) async fn register_net_gateway_launch<N>(
    db: &crate::db::SharedConnection,
    sandbox_id: &str,
    uid: u32,
    launch_netgtw: N,
) -> Result<pplx_space_node_mgr_client::proto::LaunchResponse, Status>
where
    N: std::future::Future<
            Output = Result<pplx_space_node_mgr_client::proto::LaunchResponse, Status>,
        >,
{
    let response = launch_netgtw.await?;
    {
        let db = crate::node_state_sync::connection_or_signal_failure(db)
            .map_err(|error| Status::internal(error.to_string()))?;
        crate::db::update_netgtw_pid(&db, sandbox_id, uid, response.pid)
            .map_err(|e| Status::internal(format!("db net-gateway update failed: {e}")))?;
    }
    Ok(response)
}

/// Whether a gateway checks a pulled policy against the digest in its
/// reference, as its answer says. Only a checked reference is recorded.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum DigestCheck {
    Verified,
    Unchecked,
}

impl DigestCheck {
    fn from_answer(verifies_policy_digest: bool) -> Self {
        if verifies_policy_digest {
            Self::Verified
        } else {
            Self::Unchecked
        }
    }

    /// The reference to record for a gateway that installed `reference`: the
    /// reference when the gateway checked it, otherwise empty.
    pub(super) fn installed_reference(self, reference: &EffectiveNetworkPolicyRef) -> String {
        match self {
            Self::Verified => reference.to_string(),
            Self::Unchecked => String::new(),
        }
    }
}

/// What the answer that ended a refresh said.
#[derive(Debug)]
pub(super) struct ConvergedRefresh {
    pub interception_readiness: pplx_space_net_gateway_client::proto::InterceptionReadiness,
    pub digest: DigestCheck,
}

/// Wait at most 60s for Ready and the requested policy ref, including connection,
/// RPCs and backoff. A shorter caller deadline still wins. Channels are reused
/// between polls; the gateway owns all configured readiness dependencies.
pub(super) async fn refresh_network_policy(
    db: &crate::db::SharedConnection,
    sandbox_id: &str,
    expected_policy_ref: Option<&EffectiveNetworkPolicyRef>,
    reason: &'static str,
) -> Result<DigestCheck, NetworkPolicyRefreshError> {
    let client = pplx_space_spaced_client::LazyClient::new();
    let converged = refresh_network_policy_with_request(
        db,
        sandbox_id,
        expected_policy_ref,
        reason,
        |request| {
            let client = &client;
            async move {
                client
                    .get_or_connect(|| pplx_space_net_gateway_client::connect(sandbox_id))
                    .await
                    .map_err(NetworkPolicyRefreshAttemptError::Connect)?
                    .refresh_network_policy(request)
                    .await
                    .map(Response::into_inner)
                    .map_err(NetworkPolicyRefreshAttemptError::Rpc)
            }
        },
    )
    .await?;
    if converged.interception_readiness.blocks_admission() {
        spawn_interception_readiness_check(db.clone(), sandbox_id.to_owned(), reason);
    }
    Ok(converged.digest)
}

/// The gateway is refused its CA until the activation publishes the execution
/// identity, and gets it on a later retry. Some refreshes run before that
/// publication (the restore path's background refresh runs before the
/// snapshot loads), so a slow activation can still be not ready here.
/// Dependencies still not ready after this long are worth a warning.
const INTERCEPTION_NOT_READY_WARN_AFTER: Duration = Duration::from_secs(5);
const INTERCEPTION_READINESS_CHECK_TIMEOUT: Duration = Duration::from_secs(5);
const NETWORK_POLICY_READ_TIMEOUT: Duration = Duration::from_secs(5);

/// What the delayed re-check of a gateway's TLS-interception readiness found.
#[derive(Debug, PartialEq)]
enum InterceptionRecheck {
    /// The gateway that was asked is no longer the sandbox's, or its sandbox
    /// is tearing it down; a later activation's gateway has its own check.
    GatewayGone,
    Ready,
    NotReady(pplx_space_net_gateway_client::proto::InterceptionReadiness),
    /// The gateway is still registered but its readiness could not be read.
    Failed(String),
}

/// Ask the sandbox's gateway again, once [`INTERCEPTION_NOT_READY_WARN_AFTER`]
/// has passed, whether TLS-interception dependencies a network-policy refresh
/// saw not ready are ready now, and warn if they are not or the gateway cannot
/// say.
fn spawn_interception_readiness_check(
    db: crate::db::SharedConnection,
    sandbox_id: String,
    reason: &'static str,
) {
    let Some(gateway) = current_net_gateway_pid(&db, &sandbox_id) else {
        return;
    };
    let span = super::drain::detached_trace_span("InterceptionReadinessCheck", &sandbox_id);
    tokio::spawn(
        async move {
            tokio::time::sleep(INTERCEPTION_NOT_READY_WARN_AFTER).await;
            let recheck = recheck_interception_readiness(&db, &sandbox_id, gateway, || async {
                let mut client = pplx_space_net_gateway_client::connect(&sandbox_id)
                    .await
                    .map_err(|error| error.to_string())?;
                client
                    .get_network_state(
                        pplx_space_net_gateway_client::proto::GetNetworkStateRequest {},
                    )
                    .await
                    .map(Response::into_inner)
                    .map_err(|status| status.to_string())
            })
            .await;
            match recheck {
                InterceptionRecheck::GatewayGone | InterceptionRecheck::Ready => {}
                InterceptionRecheck::NotReady(interception_readiness) => tracing::warn!(
                    sandbox_id,
                    reason,
                    interception_readiness = interception_readiness.as_str(),
                    not_ready_after_ms = INTERCEPTION_NOT_READY_WARN_AFTER.as_millis() as u64,
                    "TLS interception dependencies still not ready after network policy refresh; guest egress fails closed until they are"
                ),
                InterceptionRecheck::Failed(error) => tracing::warn!(
                    sandbox_id,
                    reason,
                    %error,
                    not_ready_after_ms = INTERCEPTION_NOT_READY_WARN_AFTER.as_millis() as u64,
                    "TLS interception readiness could not be re-checked after network policy refresh; guest egress fails closed while its dependencies are not ready"
                ),
            }
        }
        .instrument(span),
    );
}

/// Read `gateway`'s network state with `get_network_state` while it is the
/// sandbox's registered gateway. Its answer, or its failure to answer, counts
/// only if the gateway is still registered once the call returns.
async fn recheck_interception_readiness<F, Fut>(
    db: &crate::db::SharedConnection,
    sandbox_id: &str,
    gateway: u32,
    get_network_state: F,
) -> InterceptionRecheck
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<
            Output = Result<pplx_space_net_gateway_client::proto::GetNetworkStateResponse, String>,
        >,
{
    if current_net_gateway_pid(db, sandbox_id) != Some(gateway) {
        return InterceptionRecheck::GatewayGone;
    }
    let state = tokio::time::timeout(INTERCEPTION_READINESS_CHECK_TIMEOUT, get_network_state())
        .await
        .unwrap_or_else(|_| Err("timed out".to_owned()));
    if current_net_gateway_pid(db, sandbox_id) != Some(gateway) {
        return InterceptionRecheck::GatewayGone;
    }
    let state = match state {
        Ok(state) => state,
        Err(error) => return InterceptionRecheck::Failed(error),
    };
    let interception_readiness =
        pplx_space_net_gateway_client::proto::InterceptionReadiness::try_from(
            state.interception_readiness,
        )
        .unwrap_or(pplx_space_net_gateway_client::proto::InterceptionReadiness::Unspecified);
    if interception_readiness.blocks_admission() {
        InterceptionRecheck::NotReady(interception_readiness)
    } else {
        InterceptionRecheck::Ready
    }
}

/// The registered net-gateway of a sandbox that can still have a live one and
/// is not tearing it down.
fn current_net_gateway_pid(db: &crate::db::SharedConnection, sandbox_id: &str) -> Option<u32> {
    let db = crate::node_state_sync::connection_or_signal_failure(db).ok()?;
    crate::db::read::sandbox(&db, sandbox_id)
        .ok()
        .flatten()
        .filter(|sandbox| {
            sandbox.state.can_authorize_net_gateway()
                && !matches!(
                    sandbox.state.unowned(),
                    Some(SandboxState::Stopping | SandboxState::Suspending)
                )
        })
        .and_then(|sandbox| sandbox.netgtw_pid)
}

pub(super) async fn refresh_network_policy_with_request<F, Fut>(
    db: &crate::db::SharedConnection,
    sandbox_id: &str,
    expected_policy_ref: Option<&EffectiveNetworkPolicyRef>,
    reason: &'static str,
    mut refresh: F,
) -> Result<ConvergedRefresh, NetworkPolicyRefreshError>
where
    F: FnMut(pplx_space_net_gateway_client::proto::RefreshNetworkPolicyRequest) -> Fut,
    Fut: std::future::Future<
            Output = Result<
                pplx_space_net_gateway_client::proto::RefreshNetworkPolicyResponse,
                NetworkPolicyRefreshAttemptError,
            >,
        >,
{
    let mut observation = readiness_metrics::manager_wait(reason);
    let deadline = tokio::time::Instant::now() + NETWORK_GATEWAY_READINESS_TIMEOUT;
    // An empty expected ref tells the net-gateway (and the client-side match
    // below) to accept whatever the current effective policy is once the
    // gateway reaches Ready, rather than asserting a specific ref. The cold
    // start gate, the restore finalizer and the restore's background refresh
    // (`spawn_network_policy_refresh`) all rely on this, so their own requests
    // can't turn a SetNetworkPolicy or template change landing mid-activation
    // into a policy_ref_mismatch, fail the activation, or clear the gateway's
    // installed policy. Callers that assert a ref, such as the reconciler, are
    // not covered by this.
    let request = pplx_space_net_gateway_client::proto::RefreshNetworkPolicyRequest {
        expected_policy_ref: expected_policy_ref
            .map(ToString::to_string)
            .unwrap_or_default(),
        reason: reason.to_string(),
        unless_enforcing_egress_forward_rules: false,
    };
    emit_sandbox_event(
        sandbox_id,
        SandboxEventType::NetworkPolicyRefreshStarted,
        SandboxEventSource::SbxManager,
        SandboxEventDetails::default()
            .reason(reason)
            .expected_network_policy_ref(request.expected_policy_ref.clone()),
    );

    let mut last_error = None;
    let mut abandon_reason = None;
    // Keep the fast initial retries, then poll at the capped interval until the
    // overall deadline instead of exhausting attempts before startup completes.
    for delay in NETWORK_POLICY_PUSH_RETRY_DELAYS
        .into_iter()
        .chain(std::iter::repeat(Duration::from_secs(10)))
    {
        tokio::select! {
            biased;
            () = tokio::time::sleep_until(deadline) => break,
            () = tokio::time::sleep(delay) => {}
        }
        // A refresh can outlive its sandbox: the delete path tears down the
        // gateway and its control socket while this loop is mid-schedule, and
        // each connect below then burns its full multi-second retry budget
        // against a socket that can never come back. Re-read the row so a
        // teardown landing mid-schedule stops the loop at the next iteration.
        if let Some(reason) = refresh_abandon_reason(db, sandbox_id)? {
            abandon_reason = Some(reason);
            break;
        }
        let response = tokio::select! {
            biased;
            () = tokio::time::sleep_until(deadline) => break,
            response = refresh(request.clone()) => response,
        };
        // A lifecycle transition can race the RPC. Do not publish
        // readiness for an activation that is no longer current.
        if let Some(reason) = refresh_abandon_reason(db, sandbox_id)? {
            abandon_reason = Some(reason);
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        match response {
            Ok(response) => {
                let state =
                    pplx_space_net_gateway_client::proto::NetworkState::try_from(response.state)
                        .unwrap_or(pplx_space_net_gateway_client::proto::NetworkState::Unspecified);
                if state == pplx_space_net_gateway_client::proto::NetworkState::Ready
                    && effective_network_policy_refs_match(
                        &response.installed_policy_ref,
                        &request.expected_policy_ref,
                    )
                {
                    observation.outcome = ReadinessOutcome::Ready;
                    crate::metrics::reconcile::network_policy_push("ok");
                    // Ready + matching ref is the whole start gate. The
                    // gateway reports TLS-interception dependency readiness
                    // separately; when it is not ready the sandbox still
                    // starts and guest egress fails closed per connection
                    // until the CA arrives. Surface it, never
                    // fail on it. A gateway normally gets its CA moments
                    // after the start publishes its identity, so this is
                    // expected; the caller warns if it lasts.
                    let interception_readiness =
                        pplx_space_net_gateway_client::proto::InterceptionReadiness::try_from(
                            response.interception_readiness,
                        )
                        .unwrap_or(
                            pplx_space_net_gateway_client::proto::InterceptionReadiness::Unspecified,
                        );
                    if interception_readiness.blocks_admission() {
                        crate::metrics::reconcile::network_policy_interception_not_ready(reason);
                    }
                    tracing::info!(
                        sandbox_id,
                        expected_policy_ref = %request.expected_policy_ref,
                        interception_readiness = interception_readiness.as_str(),
                        "network policy refreshed in net-gateway"
                    );
                    let digest = DigestCheck::from_answer(response.verifies_policy_digest);
                    emit_sandbox_event(
                        sandbox_id,
                        SandboxEventType::NetworkPolicyRefreshCompleted,
                        SandboxEventSource::SbxManager,
                        SandboxEventDetails::default()
                            .reason(reason)
                            .network_state(state.to_string())
                            .interception_readiness(interception_readiness.as_str())
                            .expected_network_policy_ref(request.expected_policy_ref.clone())
                            .installed_network_policy_ref(response.installed_policy_ref),
                    );
                    return Ok(ConvergedRefresh {
                        interception_readiness,
                        digest,
                    });
                }
                let last_error_kind =
                    pplx_space_net_gateway_client::proto::NetworkPolicyErrorKind::try_from(
                        response.last_error_kind,
                    )
                    .unwrap_or(pplx_space_net_gateway_client::proto::NetworkPolicyErrorKind::None);
                last_error = Some(NetworkPolicyRefreshAttemptError::NotConverged {
                    state,
                    installed_policy_ref: response.installed_policy_ref,
                    expected_policy_ref: request.expected_policy_ref.clone(),
                    last_error_kind,
                    last_error: response.last_error,
                });
            }
            Err(error) => {
                last_error = Some(error);
            }
        }
    }

    crate::metrics::reconcile::network_policy_push("error");
    let error = if let Some(reason) = abandon_reason {
        observation.outcome = ReadinessOutcome::Abandoned;
        NetworkPolicyRefreshError::Abandoned(reason)
    } else {
        observation.outcome = ReadinessOutcome::TimedOut;
        NetworkPolicyRefreshError::Retryable(
            last_error.unwrap_or(NetworkPolicyRefreshAttemptError::Unavailable),
        )
    };
    emit_sandbox_event(
        sandbox_id,
        SandboxEventType::NetworkPolicyRefreshFailed,
        SandboxEventSource::SbxManager,
        SandboxEventDetails::default()
            .reason(reason)
            .expected_network_policy_ref(request.expected_policy_ref)
            .error(error.event_detail()),
    );
    Err(error)
}

/// Why a policy refresh must stop retrying before finishing its schedule.
///
/// Both variants mean the net-gateway control socket can never become
/// connectable again, so the remaining connect attempts would only burn the
/// retry budget against a dead socket. Its error display is the single source
/// of truth for the log line and the `Status` failure message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(super) enum RefreshAbandonReason {
    /// The sandbox row is gone — the sandbox has been deleted.
    #[error("refresh abandoned: sandbox row no longer exists")]
    SandboxRowGone,
    /// The row's state has left the launch-through-teardown window in which a
    /// live, policy-pulling net-gateway can exist
    /// ([`SandboxState::can_authorize_net_gateway`]).
    #[error("refresh abandoned: sandbox state {0} cannot have a live net-gateway")]
    StateCannotAuthorizeGateway(SandboxStatus),
}

/// The reason a policy refresh should stop retrying, or `None` to keep going.
///
/// Abandons when the sandbox row is gone or its state has left the
/// launch-through-teardown window in which a live, policy-pulling net-gateway
/// can exist ([`SandboxState::can_authorize_net_gateway`]). A row read failure
/// keeps retrying: a transient DB error must not abandon a refresh the gateway
/// could still confirm.
fn refresh_abandon_reason(
    db: &crate::db::SharedConnection,
    sandbox_id: &str,
) -> Result<Option<RefreshAbandonReason>, crate::node_state_sync::DatabaseMutexPoisoned> {
    let db = crate::node_state_sync::connection_or_signal_failure(db)?;
    Ok(match crate::db::read::sandbox(&db, sandbox_id) {
        Ok(None) => Some(RefreshAbandonReason::SandboxRowGone),
        Ok(Some(sandbox)) if !sandbox.state.can_authorize_net_gateway() => Some(
            RefreshAbandonReason::StateCannotAuthorizeGateway(sandbox.state),
        ),
        Ok(Some(_)) => None,
        Err(error) => {
            tracing::debug!(
                sandbox_id,
                %error,
                "sandbox row read failed during network policy refresh; continuing"
            );
            None
        }
    })
}

/// Nudge a freshly launched net-gateway to hydrate while the rest of the
/// activation proceeds.
///
/// This asserts no policy ref. The gateway pulls the current effective policy
/// from host-control, so a ref resolved by the caller can only match it or be
/// older. With a policy change committed after that resolution (a per-sandbox
/// override or a template policy update), an asserted ref would make a poll
/// force a re-pull that the gateway rejects as a mismatch, clearing its
/// installed policy until something re-pulls. Later policy changes are pushed
/// by their own write path and the reconciler, not by this refresh.
pub(super) fn spawn_network_policy_refresh(
    db: crate::db::SharedConnection,
    sandbox_id: String,
    reason: &'static str,
) {
    let span_sandbox_id = sandbox_id.clone();
    tokio::spawn(
        async move {
            if let Err(error) = refresh_network_policy(&db, &sandbox_id, None, reason).await {
                tracing::warn!(
                    sandbox_id,
                    reason,
                    %error,
                    "background net-gateway policy push failed"
                );
                super::drain::record_detached_failure(&error.to_string());
            }
        }
        .instrument(super::drain::detached_trace_span(
            "NetworkPolicyRefresh",
            &span_sandbox_id,
        )),
    );
}

pub(super) async fn push_route_identity(
    sandbox_id: &str,
    identity: &SpaceApiRouteIdentity,
) -> Result<NetGatewayRouteIdentityPushOutcome, Status> {
    let Some(identity_payload) = prepare_route_identity_push(sandbox_id, identity) else {
        return Ok(NetGatewayRouteIdentityPushOutcome::Absent);
    };
    let span = net_gateway_client_span("SetRouteIdentity", sandbox_id);
    let push = set_route_identity(identity_payload, sandbox_id, &span).await;
    finish_route_identity_push(sandbox_id, &span, push)
}

fn prepare_route_identity_push(
    sandbox_id: &str,
    identity: &SpaceApiRouteIdentity,
) -> Option<pplx_space_net_gateway_client::proto::SpaceApiRouteIdentity> {
    let Some(identity_payload) = route_identity_to_netgtw_proto(sandbox_id, identity) else {
        net_gateway_route_security_push(Operation::Identity, Outcome::Absent);
        tracing::debug!(sandbox_id, "no local route identity to push");
        return None;
    };
    Some(identity_payload)
}

fn finish_route_identity_push(
    sandbox_id: &str,
    span: &tracing::Span,
    push: Result<u32, NetGatewayRouteIdentityPushError>,
) -> Result<NetGatewayRouteIdentityPushOutcome, Status> {
    let rejection = push.as_ref().err().map(ToString::to_string);
    let classified = classify_route_identity_push(push);
    record_route_security_push_span(
        span,
        Operation::Identity,
        classified.as_ref().map_or_else(
            NetGatewayRouteIdentityPushError::metric_outcome,
            |outcome| outcome.metric_outcome(),
        ),
        rejection.as_deref(),
    );
    match classified {
        Ok(outcome) => {
            match outcome {
                NetGatewayRouteIdentityPushOutcome::Applied { .. } => {}
                NetGatewayRouteIdentityPushOutcome::Absent => {}
                NetGatewayRouteIdentityPushOutcome::Diverged => tracing::warn!(
                    sandbox_id,
                    rejection,
                    "net-gateway route identity is ahead of or conflicts with local state"
                ),
            }
            Ok(outcome)
        }
        Err(error) => Err(route_identity_push_status(error)),
    }
}

fn classify_route_identity_push(
    result: Result<u32, NetGatewayRouteIdentityPushError>,
) -> Result<NetGatewayRouteIdentityPushOutcome, NetGatewayRouteIdentityPushError> {
    match result {
        Ok(version) if version < pplx_space_net_gateway_client::IDENTITY_PROFILE_VERSION => Err(
            NetGatewayRouteIdentityPushError::UnsupportedProfile(version),
        ),
        Ok(identity_profile_version) => Ok(NetGatewayRouteIdentityPushOutcome::Applied {
            identity_profile_version,
        }),
        // Sandbox mismatch, a stale generation, and a same-generation conflict
        // are all persistent for an unchanged payload, so retrying the identical
        // identity cannot repair them and must not starve verification-key push.
        Err(NetGatewayRouteIdentityPushError::Rpc(error))
            if error.code() == tonic::Code::FailedPrecondition =>
        {
            Ok(NetGatewayRouteIdentityPushOutcome::Diverged)
        }
        Err(error) => Err(error),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum NetGatewayRouteIdentityPushOutcome {
    Applied {
        identity_profile_version: u32,
    },
    /// There was no local route identity to send, so no RPC was made.
    Absent,
    /// The gateway holds route identity state this push cannot reconcile.
    Diverged,
}

impl NetGatewayRouteIdentityPushOutcome {
    pub(super) const fn identity_profile_version(self) -> Option<u32> {
        match self {
            Self::Applied {
                identity_profile_version,
            } => Some(identity_profile_version),
            Self::Absent | Self::Diverged => None,
        }
    }

    const fn metric_outcome(self) -> Outcome {
        match self {
            Self::Applied { .. } => Outcome::Applied,
            Self::Absent => Outcome::Absent,
            Self::Diverged => Outcome::Diverged,
        }
    }
}

async fn set_route_identity(
    identity: pplx_space_net_gateway_client::proto::SpaceApiRouteIdentity,
    sandbox_id: &str,
    span: &tracing::Span,
) -> Result<u32, NetGatewayRouteIdentityPushError> {
    let request = pplx_space_net_gateway_client::proto::SetRouteIdentityRequest {
        identity: Some(identity),
    };
    async {
        let mut client = pplx_space_net_gateway_client::connect(sandbox_id)
            .await
            .map_err(NetGatewayRouteIdentityPushError::Connect)?;
        set_route_identity_with_client(&mut client, request).await
    }
    .instrument(span.clone())
    .await
}

async fn set_route_identity_with_client(
    client: &mut pplx_space_net_gateway_client::NetGatewayControlGrpcClient,
    request: pplx_space_net_gateway_client::proto::SetRouteIdentityRequest,
) -> Result<u32, NetGatewayRouteIdentityPushError> {
    let response = client
        .set_route_identity(unsupported_by_older_gateway(request))
        .await
        .map_err(NetGatewayRouteIdentityPushError::Rpc)?;
    Ok(response.into_inner().identity_profile_version)
}

pub(super) async fn push_route_verification_keys(
    sandbox_id: &str,
    identity_profile_version: Option<u32>,
    bundle: &pplx_space_api_route::ed25519::SpaceApiRouteEd25519VerificationBundle,
) -> Result<NetGatewayRouteVerificationKeyPushOutcome, Status> {
    validate_route_verification_profile(identity_profile_version)?;
    let (expected_generation, request) = route_verification_keys_request(bundle);
    let span = net_gateway_client_span("SetRouteVerificationKeys", sandbox_id);
    span.record("expected_generation", expected_generation.get());
    let result = async {
        let mut client = pplx_space_net_gateway_client::connect(sandbox_id)
            .await
            .map_err(NetGatewayRouteVerificationKeyPushError::Connect)?;
        set_route_verification_keys_with_client(&mut client, request, expected_generation).await
    }
    .instrument(span.clone())
    .await;
    finish_route_verification_key_push(&span, result)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct NetGatewayRouteSecurityPushOutcome {
    pub(super) identity: NetGatewayRouteIdentityPushOutcome,
    pub(super) verification_keys: Option<NetGatewayRouteVerificationKeyPushOutcome>,
}

/// Publish the route identity and verification keys over one gateway connection.
/// Wake uses a shorter connection policy than background reconciliation because
/// this operation runs synchronously on the lifecycle request path.
pub(super) async fn push_route_security_with_retry_policy(
    sandbox_id: &str,
    identity: &SpaceApiRouteIdentity,
    verification_bundle: Option<
        &pplx_space_api_route::ed25519::SpaceApiRouteEd25519VerificationBundle,
    >,
    retry_policy: pplx_space_common_grpc::GrpcRetryPolicy,
) -> Result<NetGatewayRouteSecurityPushOutcome, Status> {
    let Some(identity_payload) = prepare_route_identity_push(sandbox_id, identity) else {
        return Ok(NetGatewayRouteSecurityPushOutcome {
            identity: NetGatewayRouteIdentityPushOutcome::Absent,
            verification_keys: None,
        });
    };

    let identity_span = net_gateway_client_span("SetRouteIdentity", sandbox_id);
    let client = pplx_space_net_gateway_client::connect_with_retry_policy(sandbox_id, retry_policy);
    let mut client = match client.instrument(identity_span.clone()).await {
        Ok(client) => client,
        Err(error) => {
            return finish_route_identity_push(
                sandbox_id,
                &identity_span,
                Err(NetGatewayRouteIdentityPushError::Connect(error)),
            )
            .map(|identity| NetGatewayRouteSecurityPushOutcome {
                identity,
                verification_keys: None,
            });
        }
    };
    let request = pplx_space_net_gateway_client::proto::SetRouteIdentityRequest {
        identity: Some(identity_payload),
    };
    let push = set_route_identity_with_client(&mut client, request)
        .instrument(identity_span.clone())
        .await;
    let identity = finish_route_identity_push(sandbox_id, &identity_span, push)?;
    let verification_keys = match (verification_bundle, identity.identity_profile_version()) {
        (Some(bundle), Some(identity_profile_version)) => Some(
            push_route_verification_keys_with_client(
                &mut client,
                sandbox_id,
                Some(identity_profile_version),
                bundle,
            )
            .await?,
        ),
        (None, _) | (Some(_), None) => None,
    };
    Ok(NetGatewayRouteSecurityPushOutcome {
        identity,
        verification_keys,
    })
}

async fn push_route_verification_keys_with_client(
    client: &mut pplx_space_net_gateway_client::NetGatewayControlGrpcClient,
    sandbox_id: &str,
    identity_profile_version: Option<u32>,
    bundle: &pplx_space_api_route::ed25519::SpaceApiRouteEd25519VerificationBundle,
) -> Result<NetGatewayRouteVerificationKeyPushOutcome, Status> {
    validate_route_verification_profile(identity_profile_version)?;
    let (expected_generation, request) = route_verification_keys_request(bundle);
    let span = net_gateway_client_span("SetRouteVerificationKeys", sandbox_id);
    span.record("expected_generation", expected_generation.get());
    let result = set_route_verification_keys_with_client(client, request, expected_generation)
        .instrument(span.clone())
        .await;
    finish_route_verification_key_push(&span, result)
}

fn route_verification_keys_request(
    bundle: &pplx_space_api_route::ed25519::SpaceApiRouteEd25519VerificationBundle,
) -> (
    pplx_space_api_route::ed25519::SpaceApiRouteEd25519VerificationGeneration,
    pplx_space_net_gateway_client::proto::SetRouteVerificationKeysRequest,
) {
    (
        bundle.generation,
        pplx_space_net_gateway_client::proto::SetRouteVerificationKeysRequest {
            generation: bundle.generation.get(),
            keys: bundle
                .keys
                .iter()
                .map(
                    |key| pplx_space_net_gateway_client::proto::RouteVerificationKey {
                        key_id: key.key_id.to_string(),
                        ed25519_public_key: key.public_key.clone(),
                    },
                )
                .collect(),
            issuer: bundle.issuer.to_string(),
            cluster_id: bundle.cluster_id.to_string(),
        },
    )
}

async fn set_route_verification_keys_with_client(
    client: &mut pplx_space_net_gateway_client::NetGatewayControlGrpcClient,
    request: pplx_space_net_gateway_client::proto::SetRouteVerificationKeysRequest,
    expected_generation: pplx_space_api_route::ed25519::SpaceApiRouteEd25519VerificationGeneration,
) -> Result<NetGatewayRouteVerificationKeyPushOutcome, NetGatewayRouteVerificationKeyPushError> {
    classify_route_verification_key_response(
        client
            .set_route_verification_keys(unsupported_by_older_gateway(request))
            .await
            .map(tonic::Response::into_inner),
        expected_generation,
    )
}

fn classify_route_verification_key_response(
    response: Result<
        pplx_space_net_gateway_client::proto::SetRouteVerificationKeysResponse,
        Status,
    >,
    expected_generation: pplx_space_api_route::ed25519::SpaceApiRouteEd25519VerificationGeneration,
) -> Result<NetGatewayRouteVerificationKeyPushOutcome, NetGatewayRouteVerificationKeyPushError> {
    let applied_generation = response
        .map_err(NetGatewayRouteVerificationKeyPushError::Rpc)?
        .generation;
    if applied_generation != expected_generation.get() {
        return Err(
            NetGatewayRouteVerificationKeyPushError::GenerationMismatch {
                expected: expected_generation.get(),
                applied: applied_generation,
            },
        );
    }
    Ok(NetGatewayRouteVerificationKeyPushOutcome::Applied)
}

fn finish_route_verification_key_push(
    span: &tracing::Span,
    result: Result<
        NetGatewayRouteVerificationKeyPushOutcome,
        NetGatewayRouteVerificationKeyPushError,
    >,
) -> Result<NetGatewayRouteVerificationKeyPushOutcome, Status> {
    let failure = result.as_ref().err().map(ToString::to_string);
    record_route_security_push_span(
        span,
        Operation::VerificationKeys,
        result.as_ref().map_or_else(
            NetGatewayRouteVerificationKeyPushError::metric_outcome,
            |outcome| outcome.metric_outcome(),
        ),
        failure.as_deref(),
    );
    result.map_err(route_verification_key_push_status)
}

/// The client span both route-security pushes share. Fields the two RPCs do
/// not both set are declared `Empty` so a single builder can serve both; an
/// `Empty` field that is never recorded is omitted from the emitted span.
fn net_gateway_client_span(rpc_method: &'static str, sandbox_id: &str) -> tracing::Span {
    tracing::info_span!(
        "net_gateway.route_security_push",
        otel.kind = "client",
        "operation.name" = "grpc.client",
        rpc.system = "grpc",
        rpc.service = "net_gateway.control",
        rpc.method = rpc_method,
        network.transport = "unix",
        sandbox_id,
        expected_generation = tracing::field::Empty,
        route_security.outcome = tracing::field::Empty,
        otel.status_code = tracing::field::Empty,
        otel.status_description = tracing::field::Empty,
    )
}

/// Send a route-security push expecting UNIMPLEMENTED: a gateway keeps the
/// binary it was launched with, so one launched before these RPCs existed
/// answers them so until it is cycled. Its client span does not record that
/// answer as an error; the push records it as `unsupported`.
fn unsupported_by_older_gateway<T>(message: T) -> tonic::Request<T> {
    let mut request = tonic::Request::new(message);
    pplx_space_common_grpc::ExpectedGrpcStatus::new(tonic::Code::Unimplemented).mark(&mut request);
    request
}

/// Record the outcome of a route-security RPC on its client span and emit the
/// matching counter, so the span tag and the metric tag cannot drift when an
/// RPC was attempted. Pre-RPC outcomes emit only the counter because no client
/// span exists.
///
/// Identity divergence and a gateway too old for the RPC are classified
/// outcomes; every other failure is an error.
fn record_route_security_push_span(
    span: &tracing::Span,
    operation: Operation,
    outcome: Outcome,
    failure: Option<&str>,
) {
    span.record("route_security.outcome", outcome.as_str());
    if outcome == Outcome::Failed {
        span.record("otel.status_code", "ERROR");
        if let Some(failure) = failure {
            span.record("otel.status_description", failure);
        }
    } else {
        span.record("otel.status_code", "OK");
    }
    net_gateway_route_security_push(operation, outcome);
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum NetGatewayRouteVerificationKeyPushOutcome {
    Applied,
}

impl NetGatewayRouteVerificationKeyPushOutcome {
    const fn metric_outcome(
        self,
    ) -> crate::metrics::sandbox::worker::NetGatewayRouteSecurityPushOutcome {
        use crate::metrics::sandbox::worker::NetGatewayRouteSecurityPushOutcome as Outcome;
        match self {
            Self::Applied => Outcome::Applied,
        }
    }
}

/// An unknown profile comes from a failed identity update, so still probe the
/// key RPC. A known pre-verification gateway must be replaced, not acknowledged.
fn validate_route_verification_profile(
    identity_profile_version: Option<u32>,
) -> Result<(), Status> {
    if identity_profile_version.is_some_and(|version| {
        version < pplx_space_net_gateway_client::MIN_IDENTITY_PROFILE_VERSION_FOR_VERIFICATION_KEYS
    }) {
        return Err(Status::failed_precondition(
            "net-gateway identity profile cannot accept verification keys; cycle the gateway",
        ));
    }
    Ok(())
}

fn route_verification_key_push_status(error: NetGatewayRouteVerificationKeyPushError) -> Status {
    if error.is_unsupported() {
        return Status::unimplemented(
            "net-gateway does not implement route verification keys; cycle the gateway",
        );
    }
    Status::internal(format!(
        "could not push route verification keys to netgtw: {error}"
    ))
}

fn route_identity_push_status(error: NetGatewayRouteIdentityPushError) -> Status {
    if let NetGatewayRouteIdentityPushError::UnsupportedProfile(version) = error {
        return Status::unimplemented(format!(
            "net-gateway identity profile {version} is unsupported; cycle the gateway"
        ));
    }
    if let NetGatewayRouteIdentityPushError::Rpc(status) = &error
        && status.code() == tonic::Code::Unimplemented
    {
        return Status::unimplemented(
            "net-gateway does not implement route identity synchronization; cycle the gateway",
        );
    }
    Status::internal(format!("could not push route identity to netgtw: {error}"))
}

#[derive(Debug, thiserror::Error)]
enum NetGatewayRouteIdentityPushError {
    #[error("netgtw identity profile {0} is unsupported")]
    UnsupportedProfile(u32),
    #[error("netgtw connect failed: {0}")]
    Connect(#[from] pplx_space_net_gateway_client::ConnectError),
    #[error("netgtw SetRouteIdentity failed: {0}")]
    Rpc(#[source] Status),
}

impl NetGatewayRouteIdentityPushError {
    /// The gateway predates the route identity this build pushes.
    fn is_unsupported(&self) -> bool {
        match self {
            Self::UnsupportedProfile(_) => true,
            Self::Rpc(status) => status.code() == tonic::Code::Unimplemented,
            Self::Connect(_) => false,
        }
    }

    fn metric_outcome(&self) -> Outcome {
        if self.is_unsupported() {
            Outcome::Unsupported
        } else {
            Outcome::Failed
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum NetGatewayRouteVerificationKeyPushError {
    #[error("netgtw connect failed: {0}")]
    Connect(#[from] pplx_space_net_gateway_client::ConnectError),
    #[error("netgtw SetRouteVerificationKeys failed: {0}")]
    Rpc(#[source] Status),
    #[error(
        "netgtw route verification key generation mismatch: expected={expected}, applied={applied}"
    )]
    GenerationMismatch { expected: u64, applied: u64 },
}

impl NetGatewayRouteVerificationKeyPushError {
    /// The gateway predates the verification-key RPC.
    fn is_unsupported(&self) -> bool {
        matches!(self, Self::Rpc(status) if status.code() == tonic::Code::Unimplemented)
    }

    fn metric_outcome(&self) -> Outcome {
        if self.is_unsupported() {
            Outcome::Unsupported
        } else {
            Outcome::Failed
        }
    }
}

fn route_identity_to_netgtw_proto(
    sandbox_id: &str,
    identity: &SpaceApiRouteIdentity,
) -> Option<pplx_space_net_gateway_client::proto::SpaceApiRouteIdentity> {
    (!identity.is_absent()).then(
        || pplx_space_net_gateway_client::proto::SpaceApiRouteIdentity {
            sandbox_id: Some(sandbox_id.to_string()),
            route_generation: identity.route_generation.map(|value| value.get()),
            current_node_id: identity.current_node_id.map(|value| value.to_string()),
            substrate_kind: match identity.effective_substrate_kind() {
                Some(pplx_space_node_model::NodeManagedBy::Space) => {
                    pplx_space_net_gateway_client::proto::SandboxSubstrateKind::Direct as i32
                }
                Some(pplx_space_node_model::NodeManagedBy::Kubernetes) => {
                    pplx_space_net_gateway_client::proto::SandboxSubstrateKind::Kubernetes as i32
                }
                None => {
                    pplx_space_net_gateway_client::proto::SandboxSubstrateKind::Unspecified as i32
                }
            },
            execution_generation: identity.execution_generation.map(|value| value.get()),
            pod_uid: identity.pod_uid.as_ref().map(ToString::to_string),
            activation_attempt_id: identity
                .activation_attempt_id
                .map(|value| value.to_string()),
        },
    )
}

pub(super) async fn set_network_no_identity(
    sandbox_id: &str,
    reason: &'static str,
) -> Result<(), Status> {
    let event_details = || {
        SandboxEventDetails::default()
            .reason(reason)
            .operation("set_no_identity")
            .expected_network_policy_ref(EffectiveNetworkPolicyRef::no_identity().to_string())
    };
    emit_sandbox_event(
        sandbox_id,
        SandboxEventType::NetworkPolicyEnforcementStarted,
        SandboxEventSource::SbxManager,
        event_details(),
    );
    let request = pplx_space_net_gateway_client::proto::SetNoIdentityRequest {
        reason: reason.to_string(),
    };
    let mut client = pplx_space_net_gateway_client::connect(sandbox_id)
        .await
        .map_err(|error| {
            emit_sandbox_event(
                sandbox_id,
                SandboxEventType::NetworkPolicyEnforcementFailed,
                SandboxEventSource::SbxManager,
                event_details().error(error.to_string()),
            );
            Status::internal(format!("netgtw connect failed: {error}"))
        })?;
    let response = client
        .set_no_identity(request)
        .await
        .map_err(|error| {
            emit_sandbox_event(
                sandbox_id,
                SandboxEventType::NetworkPolicyEnforcementFailed,
                SandboxEventSource::SbxManager,
                event_details().error(error.to_string()),
            );
            Status::internal(format!("SetNoIdentity failed: {error}"))
        })?
        .into_inner();
    let state = pplx_space_net_gateway_client::proto::NetworkState::try_from(response.state)
        .unwrap_or(pplx_space_net_gateway_client::proto::NetworkState::Unspecified);
    if state == pplx_space_net_gateway_client::proto::NetworkState::NoIdentity {
        emit_sandbox_event(
            sandbox_id,
            SandboxEventType::NetworkPolicyEnforcementCompleted,
            SandboxEventSource::SbxManager,
            event_details()
                .network_state(state.to_string())
                .installed_network_policy_ref(response.installed_policy_ref)
                .result("no_identity"),
        );
        Ok(())
    } else {
        emit_sandbox_event(
            sandbox_id,
            SandboxEventType::NetworkPolicyEnforcementFailed,
            SandboxEventSource::SbxManager,
            event_details()
                .network_state(state.to_string())
                .installed_network_policy_ref(response.installed_policy_ref.clone())
                .error(response.last_error.clone()),
        );
        Err(Status::internal(format!(
            "SetNoIdentity returned state={state} installed_policy_ref={} last_error={}",
            response.installed_policy_ref, response.last_error
        )))
    }
}

pub(super) struct FetchedNetworkPolicy {
    pub policy: NetworkPolicy,
    pub installed_policy_ref: String,
    /// The gateway's state in the same snapshot as `policy`, or
    /// `Unspecified` from a gateway that predates reporting it.
    pub state: pplx_space_net_gateway_client::proto::NetworkState,
    /// Whether the gateway checks a pulled policy against its digest.
    pub digest: DigestCheck,
}

pub(super) async fn fetch_network_policy(sandbox_id: &str) -> Result<FetchedNetworkPolicy, Status> {
    bounded_network_policy_read(read_network_policy(sandbox_id)).await
}

/// Bound a gateway policy read, connection included, so a gateway that holds
/// the connection open without answering can't keep a reconcile attempt, and
/// its queue slot, from reaching the refresh's own budget.
async fn bounded_network_policy_read(
    read: impl std::future::Future<Output = Result<FetchedNetworkPolicy, Status>>,
) -> Result<FetchedNetworkPolicy, Status> {
    tokio::time::timeout(NETWORK_POLICY_READ_TIMEOUT, read)
        .await
        .unwrap_or_else(|_| {
            Err(Status::deadline_exceeded(
                "netgtw GetNetworkPolicy did not answer in time",
            ))
        })
}

/// How long a reconcile leaves a gateway's policy install to finish before it
/// refreshes the gateway anyway: twice the gateway's own 30 s install deadline,
/// so a refresh its caller dropped part-way can't hold the policy back.
const NET_GATEWAY_INSTALL_WAIT: Duration = Duration::from_secs(60);

/// What a gateway's network state says about the policy it shows.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum NetGatewayInstall {
    /// An install started within [`NET_GATEWAY_INSTALL_WAIT`]. Until it
    /// finishes, the gateway still shows its previous policy, or none.
    Installing,
    /// The installed policy is in force.
    Ready,
    /// Anything else, including a state the gateway couldn't report.
    Other,
}

/// Read the sandbox's gateway's network state.
pub(super) async fn net_gateway_install(sandbox_id: &str) -> NetGatewayInstall {
    let state = tokio::time::timeout(NETWORK_POLICY_READ_TIMEOUT, async {
        let mut client = pplx_space_net_gateway_client::connect(sandbox_id)
            .await
            .ok()?;
        client
            .get_network_state(pplx_space_net_gateway_client::proto::GetNetworkStateRequest {})
            .await
            .ok()
            .map(Response::into_inner)
    })
    .await
    .ok()
    .flatten();
    let now_unix_ms = u64::try_from(jiff::Timestamp::now().as_millisecond()).unwrap_or(0);
    state.map_or(NetGatewayInstall::Other, |state| {
        net_gateway_install_from_state(&state, now_unix_ms)
    })
}

fn net_gateway_install_from_state(
    state: &pplx_space_net_gateway_client::proto::GetNetworkStateResponse,
    now_unix_ms: u64,
) -> NetGatewayInstall {
    use pplx_space_net_gateway_client::proto::NetworkState;
    match NetworkState::try_from(state.state) {
        Ok(NetworkState::Ready) => NetGatewayInstall::Ready,
        Ok(NetworkState::PendingPolicy)
            if now_unix_ms
                .checked_sub(state.last_transition_unix_ms)
                .is_some_and(|age_ms| age_ms < NET_GATEWAY_INSTALL_WAIT.as_millis() as u64) =>
        {
            NetGatewayInstall::Installing
        }
        _ => NetGatewayInstall::Other,
    }
}

async fn read_network_policy(sandbox_id: &str) -> Result<FetchedNetworkPolicy, Status> {
    let mut client = pplx_space_net_gateway_client::connect(sandbox_id)
        .await
        .map_err(|error| Status::internal(format!("netgtw connect failed: {error}")))?;
    let response = client
        .get_network_policy(pplx_space_net_gateway_client::proto::GetNetworkPolicyRequest {})
        .await
        .map_err(|error| Status::internal(format!("GetNetworkPolicy failed: {error}")))?
        .into_inner();
    let policy = response
        .policy
        .as_ref()
        .ok_or_else(|| Status::internal("netgtw GetNetworkPolicy returned no policy"))
        .and_then(network_policy_from_proto)?;
    Ok(FetchedNetworkPolicy {
        policy,
        installed_policy_ref: response.installed_policy_ref,
        state: pplx_space_net_gateway_client::proto::NetworkState::try_from(response.state)
            .unwrap_or(pplx_space_net_gateway_client::proto::NetworkState::Unspecified),
        digest: DigestCheck::from_answer(response.verifies_policy_digest),
    })
}

/// A local override created without a generation starts its lineage at 1. A
/// cluster override keeps the caller's generation, including 0: a cluster
/// create may seed an inherited sandbox with its template's effective policy
/// at 0, below the sandbox's own lineage, and the first reconcile, at the
/// sandbox's generation (never below 1), must replace that seed with
/// inheritance rather than conflict with it.
pub(super) fn create_network_policy_generation(
    network_policy_override: Option<&NetworkPolicy>,
    requested_generation: u64,
    authority: crate::db::PolicyAuthority,
) -> u64 {
    if network_policy_override.is_some()
        && requested_generation == 0
        && authority == crate::db::PolicyAuthority::Local
    {
        1
    } else {
        requested_generation
    }
}

pub(super) fn create_network_policy_authority(
    network_policy_override: Option<&NetworkPolicy>,
    requested_authority: i32,
    inherited_authority: crate::db::PolicyAuthority,
) -> Result<crate::db::PolicyAuthority, Status> {
    if network_policy_override.is_none() {
        return Ok(inherited_authority);
    }

    crate::db::PolicyAuthority::try_from(requested_authority)
        .map_err(|error| Status::invalid_argument(error.to_string()))
}

pub(super) fn set_network_policy_desired_generation(
    sandbox: &crate::db::SandboxRow,
    policy_override: &Option<NetworkPolicy>,
    requested_generation: u64,
) -> u64 {
    if requested_generation != 0 {
        return requested_generation;
    }

    if !sandbox.network_policy_override_is_corrupt_fallback
        && sandbox.network_policy_override.as_ref() == policy_override.as_ref()
    {
        sandbox.network_policy_generation
    } else {
        sandbox.network_policy_generation.saturating_add(1).max(1)
    }
}

/// Reject `authority=local` from a forwarded service peer. `Local` is a
/// node-administrator-owned policy, used for normal standalone operation and
/// cluster overrides (a later `authority=cluster` reconcile is a no-op).
/// Only an on-node operator may set it; the node-api and
/// node-ctl service peers always push `authority=cluster`. Delegates to the
/// shared boundary in `uds-peer-auth` so sandbox-manager and template-manager stay
/// in lockstep.
pub(super) fn require_local_authority_peer(
    principal: UdsPeerPrincipal,
    authority: crate::db::PolicyAuthority,
) -> Result<(), Status> {
    pplx_space_uds_peer_auth::require_local_authority_peer(
        principal,
        authority == crate::db::PolicyAuthority::Local,
    )
}

pub(super) fn apply_decision_to_proto(decision: ApplyDecisionKind) -> i32 {
    match decision {
        ApplyDecisionKind::Skip => NetworkPolicyApplyDecision::Skip as i32,
        ApplyDecisionKind::Apply => NetworkPolicyApplyDecision::Apply as i32,
        ApplyDecisionKind::Repair => NetworkPolicyApplyDecision::Repair as i32,
        ApplyDecisionKind::Conflict => NetworkPolicyApplyDecision::Conflict as i32,
        ApplyDecisionKind::Unsupported => NetworkPolicyApplyDecision::Unsupported as i32,
    }
}

#[cfg(test)]
mod tests;
