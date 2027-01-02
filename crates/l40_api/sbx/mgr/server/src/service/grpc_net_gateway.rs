//! Operator-triggered in-place net-gateway cycling.
//!
//! Gateways keep their launch-time binary until the process is replaced, so
//! after a node deploy the fleet accumulates gateways running a pre-deploy
//! binary (they miss newer control RPCs and answer them `Unimplemented`).
//! `CycleNetGateway` kills one sandbox's gateway and relaunches it from the
//! node's current on-disk binary while leaving the Firecracker VM and its
//! lifecycle unchanged: the sandbox netns and TPROXY rules are owned outside
//! the gateway, so the replacement re-binds fresh transparent sockets and a
//! queued policy reconcile re-hydrates policy and runtime-policy mode.
//!
//! Deliberately single-sandbox and synchronous. Batching, staleness
//! selection, dry-run, and pacing live in the CLI (`space-sbxmgr
//! cycle-net-gateway`) so an operator's terminal is the rate limit and abort
//! point. In-flight guest connections through the old gateway drop; that is
//! the accepted cost of cycling and why the only automatic cycle is
//! [`SandboxManagerService::forward_rules_gate`]'s: one per sandbox and
//! installed binary, when a policy with forward rules needs a gateway that
//! enforces them.

use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use pplx_space_events::{
    SandboxEventDetails, SandboxEventSource, SandboxEventTrigger, SandboxEventType,
    emit_sandbox_event,
};
use pplx_space_linux_ids::LinuxPid;
use pplx_space_node_mgr_client::proto::StopProcessRequest;
use pplx_space_sandbox_model::SandboxId;
use tonic::{Request, Response, Status};

use super::network_runtime::{ReservedDnsUpstreamConfigError, reserved_dns_upstreams};
use super::tail_support::connect_node;
use super::{ALLOW_SANDBOX_OPERATOR, SandboxManagerService};
use crate::gateway_capabilities::{
    ForwardRulesGate, INSTALLED_GATEWAY, ReplaceOutcome, gate_forward_rules, replace_once,
};
use crate::proto::{CycleNetGatewayRequest, CycleNetGatewayResponse};
use crate::watchdog::NetGatewayRelaunchError;

#[derive(Debug, Eq, PartialEq, thiserror::Error)]
enum NetGatewayCycleError {
    #[error(transparent)]
    InvalidReservedDnsUpstreams(#[from] ReservedDnsUpstreamConfigError),
    #[error("{0}")]
    Internal(String),
}

impl NetGatewayCycleError {
    fn into_status(self) -> Status {
        match self {
            Self::InvalidReservedDnsUpstreams(error) => {
                Status::failed_precondition(error.to_string())
            }
            Self::Internal(error) => Status::internal(error),
        }
    }
}

/// Bounded waits for the old gateway to exit: after SIGTERM, then after the
/// SIGKILL escalation. The relaunch must observe the old process dead — the
/// runtime-supervisor returns the existing pid while the gateway's pid
/// symlink still resolves to a live process.
const NETGTW_CYCLE_TERM_GRACE: Duration = Duration::from_secs(3);
const NETGTW_CYCLE_KILL_GRACE: Duration = Duration::from_secs(2);
const NETGTW_CYCLE_DEATH_POLL: Duration = Duration::from_millis(100);
/// How long a gateway, including one just launched, may take to report
/// whether it enforces egress forward rules. Without an answer the policy
/// waits for a later check.
const FORWARD_RULES_STATS_TIMEOUT: Duration = Duration::from_secs(5);

/// How the old gateway process ended during a cycle, recorded on the
/// completed event. `OldProcessAlreadyGone` means a signal found the target
/// pid dead (node-manager reports `success: false` without erroring): the
/// gateway died — or the watchdog replaced it — between our liveness check
/// and the signal, which is convergence rather than failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NetGatewayKillOutcome {
    Sigterm,
    Sigkill,
    OldProcessAlreadyGone,
    /// The runtime supervisor stopped the old gateway while launching its
    /// replacement on the old gateway's listening sockets.
    Replaced,
}

impl NetGatewayKillOutcome {
    fn as_str(self) -> &'static str {
        match self {
            Self::Sigterm => "sigterm",
            Self::Sigkill => "sigkill",
            Self::OldProcessAlreadyGone => "old_process_already_gone",
            Self::Replaced => "replaced",
        }
    }
}

impl std::fmt::Display for NetGatewayKillOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl SandboxManagerService {
    pub(super) async fn cycle_net_gateway(
        &self,
        request: Request<CycleNetGatewayRequest>,
    ) -> Result<Response<CycleNetGatewayResponse>, Status> {
        self.authorize_peer(&request, "CycleNetGateway", ALLOW_SANDBOX_OPERATOR)?;
        let req = request.get_ref();
        let sandbox = self.lookup_sandbox(&req.sandbox_id)?;
        let id = sandbox.id.clone();

        if !sandbox.state.can_cycle_net_gateway() {
            return Err(Status::failed_precondition(format!(
                "cannot cycle net-gateway while sandbox is {}",
                sandbox.state
            )));
        }
        let uid = sandbox.uid.ok_or_else(|| {
            Status::failed_precondition("sandbox has no allocated uid; cannot relaunch net-gateway")
        })?;
        let old_pid = sandbox
            .netgtw_pid
            .ok_or_else(|| Status::failed_precondition("sandbox has no tracked net-gateway pid"))?;
        if !crate::watchdog::netgtw_alive(&id) {
            return Err(Status::failed_precondition(
                "net-gateway is not alive; the watchdog restarts dead gateways automatically",
            ));
        }

        let old_build_git_sha = self
            .watchdog
            .get_health(&id)
            .await
            .and_then(|health| health.netgtw_git_sha)
            .unwrap_or_default();

        let base_details = || {
            SandboxEventDetails::default()
                .trigger(SandboxEventTrigger::User)
                .operation("net_gateway_cycle")
                .net_gateway_pid(old_pid.to_string())
                .net_gateway_build_git_sha(old_build_git_sha.clone())
        };
        emit_sandbox_event(
            &id,
            SandboxEventType::NetGatewayCycleRequested,
            SandboxEventSource::SbxManager,
            base_details(),
        );
        let fail = |error: NetGatewayCycleError| {
            crate::metrics::sandbox::worker::net_gateway_cycle(
                crate::metrics::sandbox::worker::NetGatewayCycleResult::Error,
            );
            emit_sandbox_event(
                &id,
                SandboxEventType::NetGatewayCycleFailed,
                SandboxEventSource::SbxManager,
                base_details().error(error.to_string()),
            );
            error.into_status()
        };

        let (new_pid, inherited_sockets, kill_outcome) = self
            .replace_or_relaunch_netgtw(&sandbox, uid, old_pid, req.hand_over_sockets)
            .await
            .map_err(fail)?;

        crate::metrics::sandbox::worker::net_gateway_cycle(
            crate::metrics::sandbox::worker::NetGatewayCycleResult::Ok,
        );
        emit_sandbox_event(
            &id,
            SandboxEventType::NetGatewayCycleCompleted,
            SandboxEventSource::SbxManager,
            base_details()
                .pid(new_pid.to_string())
                .result(kill_outcome.as_str()),
        );

        Ok(Response::new(CycleNetGatewayResponse {
            old_pid,
            new_pid,
            old_build_git_sha,
            inherited_sockets,
        }))
    }

    /// Whether `policy` may reach `sandbox` given its forward rules: through
    /// [`Self::forward_rules_gate`] for a live gateway, or, without one, by the
    /// installed binary the next launch runs, which is unanswered until that
    /// binary has been probed. A rule-free policy may, without asking
    /// anything.
    pub(super) async fn forward_rules_check(
        &self,
        sandbox: &crate::db::SandboxRow,
        policy: &pplx_space_net_common::NetworkPolicy,
    ) -> ForwardRulesGate {
        if !policy.has_egress_forward_rules() {
            return ForwardRulesGate::Deliver;
        }
        if Self::sandbox_has_live_net_gateway(sandbox) {
            return self.forward_rules_gate(sandbox, true).await;
        }
        match INSTALLED_GATEWAY
            .installed_supports_forward_rules(crate::gateway_capabilities::gateway_program())
            .await
        {
            Some(true) => ForwardRulesGate::Deliver,
            Some(false) => ForwardRulesGate::Unsupported,
            None => ForwardRulesGate::Unanswered,
        }
    }

    /// Whether `sandbox`'s gateway may receive a policy, by
    /// [`gate_forward_rules`]. The running gateway answers through its stats.
    /// An outdated one is replaced through the gateway cycle, handing its
    /// sockets over, at most once per installed binary, and the replacement
    /// answers.
    pub(super) async fn forward_rules_gate(
        &self,
        sandbox: &crate::db::SandboxRow,
        has_rules: bool,
    ) -> ForwardRulesGate {
        let id = sandbox.id.as_str();
        let gateway_pid = AtomicU32::new(sandbox.netgtw_pid.unwrap_or(0));
        let gateway_pid = &gateway_pid;
        gate_forward_rules(
            has_rules,
            || {
                INSTALLED_GATEWAY
                    .installed_supports_forward_rules(crate::gateway_capabilities::gateway_program())
            },
            move || async move {
                gateway_supports_forward_rules(id, gateway_pid.load(Ordering::Relaxed)).await
            },
            move || async move {
                let old_pid = gateway_pid.load(Ordering::Relaxed);
                // A gateway that can't be cycled now isn't claimed; a later
                // check asks again once the sandbox settles.
                let uid = sandbox
                    .uid
                    .filter(|_| old_pid != 0 && sandbox.state.can_cycle_net_gateway())?;
                let service = self.clone();
                let sandbox = sandbox.clone();
                // A drain-tracked state writer, so a restart waits for the
                // replacement instead of handing the sandbox over mid-cycle.
                let replaced = replace_once(
                    &INSTALLED_GATEWAY,
                    crate::gateway_capabilities::gateway_program(),
                    id,
                    self.forward_rules_gateway_replacement,
                    async move {
                        service
                            .replace_gateway_for_forward_rules(&sandbox, uid, old_pid)
                            .await
                    },
                    |work| {
                        self.spawn_detached_state_writer(
                            "NetGatewayForwardRulesReplacement",
                            id,
                            work,
                        )
                        .inspect_err(|status| {
                            tracing::info!(
                                sandbox_id = %id,
                                %status,
                                "not replacing the net-gateway while Sandbox Manager drains"
                            );
                        })
                        .ok()
                    },
                )
                .await;
                if let ReplaceOutcome::Replaced(new_pid) = replaced {
                    gateway_pid.store(new_pid, Ordering::Relaxed);
                }
                replaced.gate_answer()
            },
        )
        .await
    }

    /// Replace `sandbox`'s gateway process `old_pid` through the gateway
    /// cycle, handing its sockets over, for a policy with forward rules, and
    /// record it like an operator's cycle with a system trigger. Returns the
    /// replacement's pid.
    async fn replace_gateway_for_forward_rules(
        &self,
        sandbox: &crate::db::SandboxRow,
        uid: u32,
        old_pid: u32,
    ) -> Result<u32, String> {
        let details = || {
            SandboxEventDetails::default()
                .trigger(SandboxEventTrigger::System)
                .operation("net_gateway_cycle")
                .net_gateway_pid(old_pid.to_string())
        };
        match self
            .replace_or_relaunch_netgtw(sandbox, uid, old_pid, true)
            .await
        {
            Ok((new_pid, _, kill_outcome)) => {
                crate::metrics::sandbox::worker::net_gateway_cycle(
                    crate::metrics::sandbox::worker::NetGatewayCycleResult::Ok,
                );
                emit_sandbox_event(
                    &sandbox.id,
                    SandboxEventType::NetGatewayCycleCompleted,
                    SandboxEventSource::SbxManager,
                    details()
                        .pid(new_pid.to_string())
                        .result(kill_outcome.as_str()),
                );
                Ok(new_pid)
            }
            Err(error) => {
                let message = error.to_string();
                crate::metrics::sandbox::worker::net_gateway_cycle(
                    crate::metrics::sandbox::worker::NetGatewayCycleResult::Error,
                );
                emit_sandbox_event(
                    &sandbox.id,
                    SandboxEventType::NetGatewayCycleFailed,
                    SandboxEventSource::SbxManager,
                    details().error(message.clone()),
                );
                Err(message)
            }
        }
    }

    /// Cycle the gateway, returning its replacement's pid, the sockets it
    /// took over and how the old one ended. With handover, one node-manager
    /// launch replaces the old gateway and passes its listening sockets on.
    /// Any other answer falls back to stopping and relaunching it: a node
    /// that predates the handover returns the old pid, or refuses a gateway
    /// without launch evidence, and a handover can fail after the old
    /// gateway stopped. The fallback converges whether the old gateway is
    /// still running, already gone, or replaced.
    async fn replace_or_relaunch_netgtw(
        &self,
        sandbox: &crate::db::SandboxRow,
        uid: u32,
        old_pid: u32,
        hand_over_sockets: bool,
    ) -> Result<(u32, u32, NetGatewayKillOutcome), NetGatewayCycleError> {
        self.replace_or_relaunch_netgtw_with_reserved_dns(
            sandbox,
            uid,
            old_pid,
            hand_over_sockets,
            reserved_dns_upstreams().map(|_| ()),
        )
        .await
    }

    async fn replace_or_relaunch_netgtw_with_reserved_dns(
        &self,
        sandbox: &crate::db::SandboxRow,
        uid: u32,
        old_pid: u32,
        hand_over_sockets: bool,
        reserved_dns_valid: Result<(), ReservedDnsUpstreamConfigError>,
    ) -> Result<(u32, u32, NetGatewayKillOutcome), NetGatewayCycleError> {
        // Refuse the cycle before stopping or replacing the live gateway: a
        // rejected reserved-DNS list makes every relaunch fail, so stopping
        // first would leave the sandbox without a gateway.
        reserved_dns_valid?;
        let id = &sandbox.id;
        if hand_over_sockets {
            match self.watchdog.replace_netgtw(id, uid, old_pid).await {
                Ok(replaced) if replaced.pid != old_pid => {
                    return Ok((
                        replaced.pid,
                        replaced.inherited_sockets,
                        NetGatewayKillOutcome::Replaced,
                    ));
                }
                Ok(_) => tracing::info!(
                    sandbox_id = %id,
                    old_pid,
                    "node cannot hand net-gateway sockets over; stopping and relaunching it"
                ),
                Err(NetGatewayRelaunchError::ReservedDnsUpstreams(error)) => {
                    return Err(NetGatewayCycleError::InvalidReservedDnsUpstreams(error));
                }
                Err(error) => tracing::warn!(
                    sandbox_id = %id,
                    old_pid,
                    %error,
                    "net-gateway handover failed; stopping and relaunching it"
                ),
            }
        }
        let (new_pid, kill_outcome) = self.stop_and_relaunch_netgtw(sandbox, uid, old_pid).await?;
        Ok((new_pid, 0, kill_outcome))
    }

    /// Cycle by stopping the old gateway, then launching one that binds
    /// fresh sockets: what every node supports.
    async fn stop_and_relaunch_netgtw(
        &self,
        sandbox: &crate::db::SandboxRow,
        uid: u32,
        old_pid: u32,
    ) -> Result<(u32, NetGatewayKillOutcome), NetGatewayCycleError> {
        let id = sandbox.id.clone();
        // Kill the old gateway through node-manager: SIGTERM with a bounded
        // wait, then SIGKILL. The explicit pid matters — node-manager's
        // fallback pid is whichever sidecar launched most recently.
        // `success: false` (no error) means the target pid was already gone —
        // the gateway died (or the watchdog replaced it) between our liveness
        // check and the signal. That is not a failure: skip further signaling
        // and fall through to the relaunch, which either forks a fresh
        // gateway or recovers the watchdog's already-live replacement.
        let mut node_client = connect_node(&self.node_manager).await.map_err(|error| {
            NetGatewayCycleError::Internal(format!("cannot connect to node-manager: {error}"))
        })?;
        let term_signalled = node_client
            .stop_process(StopProcessRequest {
                execution_fence: sandbox.node_execution_fence(),
                sandbox_id: id.clone(),
                signal: libc::SIGTERM as u32,
                pid: Some(old_pid),
            })
            .await
            .map_err(|error| {
                NetGatewayCycleError::Internal(format!(
                    "stop net-gateway (SIGTERM) failed: {error}"
                ))
            })?
            .get_ref()
            .success;
        let mut kill_outcome = if term_signalled {
            NetGatewayKillOutcome::Sigterm
        } else {
            NetGatewayKillOutcome::OldProcessAlreadyGone
        };
        if term_signalled && !wait_for_netgtw_death(&id, NETGTW_CYCLE_TERM_GRACE).await {
            let kill_signalled = node_client
                .stop_process(StopProcessRequest {
                    execution_fence: sandbox.node_execution_fence(),
                    sandbox_id: id.clone(),
                    signal: libc::SIGKILL as u32,
                    pid: Some(old_pid),
                })
                .await
                .map_err(|error| {
                    NetGatewayCycleError::Internal(format!(
                        "stop net-gateway (SIGKILL) failed: {error}"
                    ))
                })?
                .get_ref()
                .success;
            kill_outcome = if kill_signalled {
                NetGatewayKillOutcome::Sigkill
            } else {
                NetGatewayKillOutcome::OldProcessAlreadyGone
            };
            // Only a pid we actually signalled can legitimately still be
            // alive; if it survives SIGKILL past the grace, something is
            // wrong on the node. An unsignalled (already-gone) pid with a
            // live symlink means the watchdog already relaunched — converge.
            if kill_signalled && !wait_for_netgtw_death(&id, NETGTW_CYCLE_KILL_GRACE).await {
                return Err(NetGatewayCycleError::Internal(
                    "net-gateway did not exit after SIGKILL".to_string(),
                ));
            }
        }

        // Relaunch from the current on-disk binary. The watchdog method also
        // drops its cached (old-process) sha so State/--stale report the new
        // gateway as "unknown" until its first stats probe. If the watchdog's
        // dead-sidecar sweep races us and restarts the gateway first, the
        // runtime-supervisor recovers the already-live pid instead of forking
        // a duplicate, so this converges to one gateway either way.
        let new_pid =
            self.watchdog
                .relaunch_netgtw(&id, uid)
                .await
                .map_err(|error| match error {
                    NetGatewayRelaunchError::ReservedDnsUpstreams(error) => {
                        NetGatewayCycleError::InvalidReservedDnsUpstreams(error)
                    }
                    other => NetGatewayCycleError::Internal(format!(
                        "relaunch net-gateway failed: {other}"
                    )),
                })?;

        Ok((new_pid, kill_outcome))
    }
}

/// Whether gateway process `pid` of sandbox `sandbox_id` reports that it
/// enforces egress forward rules, or `None` without an answer. A gateway that
/// predates the report answers false.
async fn gateway_supports_forward_rules(sandbox_id: &str, pid: u32) -> Option<bool> {
    let id = sandbox_id.parse::<SandboxId>().ok()?;
    let gateway_pid = LinuxPid::try_from_u32(pid).ok();
    let answer = tokio::time::timeout(FORWARD_RULES_STATS_TIMEOUT, async {
        let mut client = crate::net_gateway_clients::client(id, gateway_pid)
            .await
            .ok()?;
        let stats = client
            .get_stats(pplx_space_net_gateway_client::proto::GetStatsRequest {})
            .await
            .ok()?;
        Some(stats.into_inner().supports_egress_forward_rules)
    })
    .await;
    let answer = answer.ok().flatten();
    if answer.is_none() {
        crate::net_gateway_clients::discard(id, gateway_pid);
    }
    answer
}

/// What asking a gateway to drop a policy it can't enforce did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum GatewayClose {
    /// The gateway re-fetched, was refused and cleared its policy.
    Closed,
    /// The gateway had already been refused.
    AlreadyClosed,
    /// The gateway didn't answer, or ended up somewhere else, such as after
    /// a policy change in between; reconcile it again.
    Recheck,
    /// The gateway that answered enforces forward rules: it replaced the one
    /// checked, so it was left alone and a later check delivers to it.
    Enforces,
}

/// The refresh a close sends. A gateway that enforces forward rules ignores
/// it, because a reconnect can deliver it to a gateway that replaced the one
/// the close checked.
fn close_request(
    expected: &pplx_space_net_common::EffectiveNetworkPolicyRef,
) -> pplx_space_net_gateway_client::proto::RefreshNetworkPolicyRequest {
    pplx_space_net_gateway_client::proto::RefreshNetworkPolicyRequest {
        expected_policy_ref: expected.to_string(),
        reason: "reconcile".to_owned(),
        unless_enforcing_egress_forward_rules: true,
    }
}

/// What a close's refresh did, from the gateway's reply.
fn close_outcome(
    reply: &pplx_space_net_gateway_client::proto::RefreshNetworkPolicyResponse,
) -> GatewayClose {
    use pplx_space_net_gateway_client::proto::{NetworkPolicyErrorKind, NetworkState};
    if reply.supports_egress_forward_rules {
        GatewayClose::Enforces
    } else if reply.state() == NetworkState::PolicyError
        && reply.last_error_kind() == NetworkPolicyErrorKind::LoaderError
    {
        GatewayClose::Closed
    } else {
        GatewayClose::Recheck
    }
}

/// The error a synchronous caller gets for a policy its gateway can't
/// enforce, given what the close did (`None` without a live gateway). It
/// rolls back on `FAILED_PRECONDITION`, so a gateway found enforcing forward
/// rules, which a retry delivers to, answers `UNAVAILABLE` instead.
pub(super) fn refusal_for_sync_caller(closed: Option<GatewayClose>) -> Status {
    if closed == Some(GatewayClose::Enforces) {
        Status::unavailable(crate::gateway_capabilities::FORWARD_RULES_GATEWAY_REPLACED)
    } else {
        Status::failed_precondition(crate::gateway_capabilities::FORWARD_RULES_UNSUPPORTED)
    }
}

/// The ref to ask a gateway to fetch so that it pulls the refused policy: the
/// refused ref itself, or, when the gateway already holds that ref, a ref no
/// policy has, since a Ready gateway skips a refresh for the ref it holds.
fn refetch_ref(
    refused: &pplx_space_net_common::EffectiveNetworkPolicyRef,
    installed: &str,
) -> pplx_space_net_common::EffectiveNetworkPolicyRef {
    if installed
        .parse::<pplx_space_net_common::EffectiveNetworkPolicyRef>()
        .is_ok_and(|installed| &installed == refused)
    {
        pplx_space_net_common::EffectiveNetworkPolicyRef::no_identity()
    } else {
        refused.clone()
    }
}

/// What a close does, given the stats of the gateway that answers, which may
/// have replaced the one the caller checked: leave alone one that enforces
/// forward rules, since a later pass delivers to it, and one already refused;
/// otherwise the ref to ask it to fetch.
fn close_step(
    stats: &pplx_space_net_gateway_client::proto::GetStatsResponse,
    refused: &pplx_space_net_common::EffectiveNetworkPolicyRef,
) -> Result<pplx_space_net_common::EffectiveNetworkPolicyRef, GatewayClose> {
    use pplx_space_net_gateway_client::proto::{NetworkPolicyErrorKind, NetworkState};
    if stats.supports_egress_forward_rules {
        return Err(GatewayClose::Enforces);
    }
    if stats.network_state() == NetworkState::PolicyError
        && stats.last_network_error_kind() == NetworkPolicyErrorKind::LoaderError
    {
        return Err(GatewayClose::AlreadyClosed);
    }
    Ok(refetch_ref(refused, &stats.installed_policy_ref))
}

/// Whether a close decided for gateway process `decided_pid` and the refused
/// policy still applies: the same process, and the sandbox's current refused
/// policy (`None` once it has no forward rules) is that one.
fn close_still_applies(
    decided_pid: Option<u32>,
    current_pid: Option<u32>,
    refused: &pplx_space_net_common::EffectiveNetworkPolicyRef,
    current: Option<&pplx_space_net_common::EffectiveNetworkPolicyRef>,
) -> bool {
    decided_pid == current_pid && current == Some(refused)
}

impl SandboxManagerService {
    /// Close `sandbox`'s gateway for the refused policy from the reconciler,
    /// under the sandbox's wake lock and only if nothing changed since the
    /// decision, so a policy change that lands meanwhile isn't undone. A busy
    /// lock or a change means a later pass decides again.
    pub(super) async fn close_unenforceable_gateway(
        &self,
        sandbox: &crate::db::SandboxRow,
        refused: &pplx_space_net_common::EffectiveNetworkPolicyRef,
    ) -> GatewayClose {
        let wake_lock = self.auto_lifecycle.wake_lock(&sandbox.id);
        let Ok(_guard) = wake_lock.try_lock() else {
            return GatewayClose::Recheck;
        };
        let Ok(current) = self.lookup_sandbox(&sandbox.id) else {
            return GatewayClose::Recheck;
        };
        let current_refused = match self.effective_network_policy(&current).await {
            Ok(effective) if effective.policy.has_egress_forward_rules() => {
                super::network_policy::effective_network_policy_ref(&current, &effective).ok()
            }
            _ => None,
        };
        if !close_still_applies(
            sandbox.netgtw_pid,
            current.netgtw_pid,
            refused,
            current_refused.as_ref(),
        ) {
            return GatewayClose::Recheck;
        }
        close_gateway_without_forward_rules(&current.id, current.netgtw_pid, refused).await
    }
}

/// Have a sandbox's gateway that still enforces an older policy fetch the
/// refused one, by [`refetch_ref`]. Host-control refuses it forward rules it
/// doesn't enforce, so it clears its policy and the sandbox's traffic stays
/// closed until a gateway that enforces them takes over. A gateway already
/// refused, or one that enforces forward rules because it replaced the one
/// the caller checked, is left alone, including one that replaced it after
/// its stats answered. The caller holds the sandbox's wake lock.
pub(super) async fn close_gateway_without_forward_rules(
    sandbox_id: &str,
    pid: Option<u32>,
    refused: &pplx_space_net_common::EffectiveNetworkPolicyRef,
) -> GatewayClose {
    let Ok(id) = sandbox_id.parse::<SandboxId>() else {
        return GatewayClose::Recheck;
    };
    let gateway_pid = pid.and_then(|pid| LinuxPid::try_from_u32(pid).ok());
    let closed = tokio::time::timeout(FORWARD_RULES_STATS_TIMEOUT, async {
        let mut client = crate::net_gateway_clients::client(id, gateway_pid)
            .await
            .ok()?;
        let stats = client
            .get_stats(pplx_space_net_gateway_client::proto::GetStatsRequest {})
            .await
            .ok()?
            .into_inner();
        let expected = match close_step(&stats, refused) {
            Ok(expected) => expected,
            Err(outcome) => return Some(outcome),
        };
        let reply = client
            .refresh_network_policy(close_request(&expected))
            .await
            .ok()?
            .into_inner();
        Some(close_outcome(&reply))
    })
    .await
    .ok()
    .flatten();
    match closed {
        Some(GatewayClose::Closed) => tracing::info!(
            sandbox_id,
            "closed a net-gateway that cannot enforce the sandbox's egress forward rules"
        ),
        Some(outcome) => tracing::debug!(sandbox_id, ?outcome, "net-gateway close step"),
        None => crate::net_gateway_clients::discard(id, gateway_pid),
    }
    closed.unwrap_or(GatewayClose::Recheck)
}

/// Poll the gateway's pid symlink until it stops resolving to a live process
/// or `grace` elapses. Returns true when the gateway is observed dead.
async fn wait_for_netgtw_death(sandbox_id: &str, grace: Duration) -> bool {
    let started = tokio::time::Instant::now();
    while crate::watchdog::netgtw_alive(sandbox_id) {
        if started.elapsed() >= grace {
            return false;
        }
        tokio::time::sleep(NETGTW_CYCLE_DEATH_POLL).await;
    }
    true
}

#[cfg(test)]
mod tests;
