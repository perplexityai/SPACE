use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::controllers::substrate::kubernetes) enum WakeRpcErrorDisposition {
    ReadinessPoll(&'static str),
    /// node-api did not accept this process's own credential. That is no
    /// verdict on the sandbox: a Pod-bound token stops validating the moment
    /// its Pod is deleted, while the process still runs out its termination.
    /// The wake is retried as an operation, by whichever executor claims it.
    CallerUnauthenticated,
    /// A node drain sealed the node, which refused the wake before any VM
    /// work: the caller retries, and the wake lands elsewhere once the drain
    /// has made the sandbox durable, or goes through once the node is
    /// undrained.
    NodeSealed,
    Fail,
}

pub(in crate::controllers::substrate::kubernetes) fn classify_wake_rpc_error(
    error: &tonic::Status,
) -> WakeRpcErrorDisposition {
    if error.code() == Code::Unauthenticated {
        return WakeRpcErrorDisposition::CallerUnauthenticated;
    }
    if error.code() == Code::FailedPrecondition
        && error
            .message()
            .contains(pplx_space_rpc_contracts::wake_signals::MISSING_RUNTIME_CONTEXT_MARKER)
    {
        return WakeRpcErrorDisposition::ReadinessPoll("missing_runtime_context");
    }
    if crate::controllers::is_activation_sealed(error) {
        return WakeRpcErrorDisposition::NodeSealed;
    }
    if error.code() == Code::FailedPrecondition
        && (error.message().contains("cannot wake") || error.message().contains("wait for"))
    {
        return WakeRpcErrorDisposition::ReadinessPoll("failed_precondition");
    }
    if error.code() == Code::Unavailable {
        return WakeRpcErrorDisposition::ReadinessPoll("unavailable");
    }
    WakeRpcErrorDisposition::Fail
}

/// The retryable [`SubstrateError::NodeSealed`] of a wake its node refused
/// because it is sealed, `node_said` being the node's refusal. `orphaned` is
/// what `note_sealed_refusal` found: a seal with no drain recorded, which
/// nothing ends on its own, so the text sends the caller to an operator
/// rather than telling it to retry.
pub(in crate::controllers::substrate::kubernetes) fn sealed_wake_refusal(
    orphaned: bool,
    node_said: &str,
) -> SubstrateError {
    let waits_for = if orphaned {
        "its node is sealed with no node drain recorded, an orphaned seal, which only an \
         operator ends by unsealing the node"
    } else {
        "its node is draining; retry shortly"
    };
    SubstrateError::NodeSealed {
        orphaned,
        message: format!("sandbox cannot be woken yet: {waits_for}: {node_said}"),
    }
}

pub(in crate::controllers::substrate::kubernetes) const KUBE_API_ERROR_MARKER: &str =
    "Kubernetes API";

pub(in crate::controllers::substrate::kubernetes) fn has_kube_api_error_marker(
    message: &str,
) -> bool {
    message.contains(KUBE_API_ERROR_MARKER)
}

pub(in crate::controllers::substrate::kubernetes) fn kube_api_unavailable(
    operation: &str,
    detail: impl std::fmt::Display,
) -> SubstrateError {
    SubstrateError::KubeApiUnavailable {
        message: format!("{operation}: {KUBE_API_ERROR_MARKER} {detail}"),
    }
}

/// Decide whether `delete_execution` should skip best-effort in-VM cleanup
/// (the stop/delete gRPC calls) for a given `resolve_pod_ip` error and proceed
/// straight to deleting the pod object.
///
/// `resolve_pod_ip` surfaces `Unavailable` when the tracked pod has no
/// reachable runtime to talk to — most importantly a `Pending+Unschedulable`
/// pod that never got an IP (e.g. a restore pinned to a now-unsuitable source
/// node via NodeAffinity). The delete path has nothing to say to such a pod,
/// so it swallows the error and falls through to the unconditional pod-delete
/// loop. Every other `resolve_pod_ip` error — DB failure, kube-API query
/// failure (including transient `429`/`5xx`/timeout mapped via
/// [`kube_api_unavailable`]), malformed pod IP — is a genuine infra fault that
/// the pod-delete loop would hit too, so it must propagate.
pub(in crate::controllers::substrate::kubernetes) fn delete_can_skip_runtime_cleanup(
    err: &SubstrateError,
) -> bool {
    matches!(
        err,
        SubstrateError::Unschedulable { .. } | SubstrateError::Unavailable { .. }
    )
}

/// Split a requested readiness timeout into the outer backstop budget and
/// the phase-aware inner deadline.
///
/// The inner deadline — which the readiness waits clamp to so their
/// phase-tagged `Timeout` (and their timeout metrics) fire first — keeps the
/// caller's full requested wait whenever it fits inside the channel-safe
/// window (`CREATE_READY_BUDGET − READY_WAIT_PHASE_MARGIN`). The
/// `READY_WAIT_PHASE_MARGIN` is reserved *above* the caller's budget by
/// pushing the outer backstop one margin later, never carved out of the
/// caller's effective wait — a wake with `ready_timeout_secs=30` still gets
/// 30s of readiness waiting. The outer backstop is provably
/// `≤ CREATE_READY_BUDGET`, so the wait always returns a structured response
/// before the node-RPC channel timeout severs the connection.
pub(in crate::controllers::substrate::kubernetes) fn ready_wait_bounds(
    requested: Duration,
) -> (Duration, Instant) {
    // `READY_WAIT_PHASE_MARGIN < CREATE_READY_BUDGET` is statically
    // asserted next to the constants, so neither bound can underflow or
    // exceed the channel-safe budget.
    SubstrateBudgets::DEFAULT.ready_wait_bounds(requested)
}

/// Time remaining until `phase_deadline`, zero once it has passed. Used to
/// clamp the `ready_timeout` handed to `poll_until_command_ready` when it
/// runs inside a budget-bounded wait.
pub(in crate::controllers::substrate::kubernetes) fn remaining_ready_window(
    phase_deadline: Instant,
) -> Duration {
    phase_deadline.saturating_duration_since(Instant::now())
}

/// How long a create waits for its guest to answer: the substrate's
/// `create_command_ready_timeout`, or the caller's shorter `requested` cap.
pub(in crate::controllers::substrate::kubernetes) fn command_ready_bound(
    substrate: Duration,
    requested: Option<Duration>,
) -> Duration {
    requested.map_or(substrate, |requested| requested.min(substrate))
}

/// Build the [`SubstrateError::Timeout`] for a command-readiness wait that
/// exhausted its deadline. `phase` attributes the timeout to the step that
/// actually stalled: `PodNeverReady` when no pod IP ever resolved,
/// `ProxyUnreachable` when the sandbox proxy never accepted a TCP
/// connection, `GuestNotReady` when it did but the guest never reported
/// ready. Node-mgr is named only when a readiness probe actually returned
/// gRPC `Unavailable` (`saw_unavailable_probe`) — that suffix is what
/// [`is_nodemgr_unreachable`] keys the brownout classification off.
pub(in crate::controllers::substrate::kubernetes) fn command_ready_timeout_error(
    phase: WaitReadyTimeoutPhase,
    saw_unavailable_probe: bool,
) -> SubstrateError {
    let message = if saw_unavailable_probe {
        format!(
            "timed out waiting for sandbox command readiness (phase: {phase}; \
             node-mgr probe returned gRPC Unavailable)"
        )
    } else {
        format!("timed out waiting for sandbox command readiness (phase: {phase})")
    };
    SubstrateError::Timeout {
        message,
        phase: Some(phase),
    }
}

/// Heuristic: does this error look like "node-mgr is unreachable / down"?
/// Used to gate the cascade-amplifier defer-cleanup path. The
/// inner gRPC errors that surface from `wait_for_pod_proxy_reachable` and
/// the pod-proxy worker client get wrapped into `SubstrateError` with the
/// underlying tonic error rendered into `message`, so we string-match on
/// those signatures rather than threading a typed cause through every
/// helper. False negatives here just degrade us to today's behavior
/// (spawn cleanup); false positives leak a pod for the reconciler to GC.
pub(in crate::controllers::substrate::kubernetes) fn is_nodemgr_unreachable(
    err: &SubstrateError,
) -> bool {
    // The command-ready wait helpers swallow `Code::Unavailable` probe
    // results and exit with `SubstrateError::Timeout` after the deadline.
    // When a probe really returned `Unavailable` the timeout message names
    // node-mgr (see `command_ready_timeout_error`), so we also match
    // Timeout to activate the defer path during the brownout symptoms this
    // code targets. Timeouts whose messages carry only a readiness phase
    // (`pod_never_ready` / `proxy_unreachable` / `guest_not_ready`) do NOT
    // match here — the create path's defer decision treats every `Timeout`
    // as defer-eligible on its own (see `create_execution`'s cleanup arm).
    let message = match err {
        SubstrateError::Unavailable { message } => message,
        SubstrateError::Timeout { message, .. } if !has_kube_api_error_marker(message) => message,
        _ => return false,
    };
    let m = message.to_ascii_lowercase();
    // Specific tonic transport phrases — avoids spurious matches on
    // unrelated words containing the "connect" substring ("reconnect",
    // "interconnect", arbitrary uses of "connection").
    m.contains("unavailable")
        || m.contains("transport")
        || m.contains("connect error")
        || m.contains("connection refused")
}
