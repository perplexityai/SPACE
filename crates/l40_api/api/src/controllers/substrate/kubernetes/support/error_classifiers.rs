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

/// Error classification for [`KubernetesSubstrate::remember_pod_node_placement_classified`].
#[derive(Debug, Clone)]
pub(in crate::controllers::substrate::kubernetes) enum PodNodePlacementError {
    /// The Kubernetes `Node` named by `pod.spec.nodeName` no longer exists
    /// (`404`) or reports no `InternalIP`, so no runtime can be reached on it.
    NodeUnreachable(SubstrateError),
    /// Apiserver query failure (non-`404`), missing `metadata.uid`, or database
    /// persistence failure.
    Substrate(SubstrateError),
}

impl PodNodePlacementError {
    pub(in crate::controllers::substrate::kubernetes) fn into_substrate_error(
        self,
    ) -> SubstrateError {
        match self {
            Self::NodeUnreachable(err) | Self::Substrate(err) => err,
        }
    }
}

/// Post-resolution node or worker revalidation required before unfenced
/// teardown takes a `NoReachableRuntime` pod delete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::controllers::substrate::kubernetes) enum NoRuntimeNodeCheck {
    /// Bound pod without a published `podIP` on a reachable `Node`; teardown
    /// confirms via the worker's `node-api` whether the runtime already started
    /// before deleting the pod object.
    BoundWithoutPodIp { node_name: String },
    /// Bound pod whose `Node` was missing or lacked `InternalIP` when resolved;
    /// teardown re-checks the `Node` after the final Pod GET and, if the `Node`
    /// has since gained an `InternalIP`, routes through worker cleanup instead
    /// of skipping `StopSandbox` and disk backup.
    NodeUnreachableAtResolve {
        node_name: String,
        published_pod_ip: Option<PodIp>,
    },
}

/// Identity preconditions captured when unfenced teardown skips worker cleanup
/// because the tracked pod has no reachable runtime (`Pending+Unschedulable`,
/// bound to a missing/`InternalIP`-less `Node`, or live without a runtime IP
/// yet). Deleting the pod under `uid` (plus `resourceVersion` whenever the
/// same pod UID could still bind or acquire a `podIP`) ensures Kubernetes
/// rejects the delete with `409 Conflict` if the pod concurrently acquires a
/// live runtime or is replaced. `generation` and `tracked_pod_uid` fence the
/// post-`DELETE` execution-row release so a concurrent successor keeps its row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::controllers::substrate::kubernetes) struct NoReachableRuntimeDeleteFence {
    pub(in crate::controllers::substrate::kubernetes) generation: i64,
    pub(in crate::controllers::substrate::kubernetes) pod_name: PodName,
    pub(in crate::controllers::substrate::kubernetes) pod_uid: PodUid,
    pub(in crate::controllers::substrate::kubernetes) tracked_pod_uid: Option<PodUid>,
    pub(in crate::controllers::substrate::kubernetes) tracked_updated_at:
        Option<time::OffsetDateTime>,
    pub(in crate::controllers::substrate::kubernetes) resource_version: Option<PodResourceVersion>,
    pub(in crate::controllers::substrate::kubernetes) node_check: Option<NoRuntimeNodeCheck>,
}

/// Error classification for [`KubernetesSubstrate::resolve_pod_instance_classified`]
/// and unfenced execution teardown.
#[derive(Debug)]
pub(in crate::controllers::substrate::kubernetes) enum ResolvePodInstanceError {
    /// The tracked pod has no reachable runtime (`Pending+Unschedulable`,
    /// bound to a Kubernetes `Node` that no longer exists or has no
    /// `InternalIP`, or live without a runtime IP yet on unfenced teardown).
    /// Unfenced teardown treats this as "no live runtime" and deletes the pod
    /// object preconditioned on `pod_fence`.
    NoReachableRuntime {
        err: SubstrateError,
        pod_fence: Option<Box<NoReachableRuntimeDeleteFence>>,
    },
    /// An active `creating` execution took ownership while unfenced teardown
    /// retried after a pod precondition conflict; teardown must defer rather
    /// than sweep the in-flight execution's pod.
    InFlightExecution { generation: i64 },
    /// Resolution exhausted its bounded re-resolve budget after a concurrent
    /// execution update invalidated its CAS fence; unfenced `Delete` maps this
    /// through `unfenced_teardown_fence_lost_error` (`NodeDeleteNotAdmitted`).
    FenceLost { message: String },
    /// Control-plane, apiserver, database, or in-flight-suspend failure that
    /// teardown must propagate instead of skipping runtime stop or backup.
    Substrate(SubstrateError),
}

impl ResolvePodInstanceError {
    pub(in crate::controllers::substrate::kubernetes) fn into_substrate_error(
        self,
    ) -> SubstrateError {
        match self {
            Self::NoReachableRuntime { err, .. } | Self::Substrate(err) => err,
            Self::InFlightExecution { generation } => SubstrateError::Unavailable {
                message: format!(
                    "Kubernetes sandbox execution generation {generation} is still in flight"
                ),
            },
            Self::FenceLost { message } => SubstrateError::Unavailable { message },
        }
    }
}

impl std::fmt::Display for ResolvePodInstanceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoReachableRuntime { err, .. } | Self::Substrate(err) => err.fmt(f),
            Self::InFlightExecution { generation } => write!(
                f,
                "Kubernetes sandbox execution generation {generation} is still in flight"
            ),
            Self::FenceLost { message } => f.write_str(message),
        }
    }
}

impl From<SubstrateError> for ResolvePodInstanceError {
    fn from(err: SubstrateError) -> Self {
        Self::Substrate(err)
    }
}

/// Decide whether unfenced teardown (`delete_execution` / `retire_execution`)
/// should skip best-effort in-VM cleanup (the stop/delete gRPC calls) and
/// proceed straight to deleting the pod object.
///
/// [`KubernetesSubstrate::resolve_pod_instance_classified`] wraps
/// `Pending+Unschedulable` pods, terminal (`Failed`/`Succeeded`) pods without
/// suspend-publication protection, and pods bound to a missing (`404`) or
/// `InternalIP`-less Kubernetes `Node` in
/// [`ResolvePodInstanceError::NoReachableRuntime`]. Every other failure — DB
/// error, kube-API query/delete failure, `SuspendInFlight`, worker confirmation
/// error, or malformed pod IP — arrives as
/// [`ResolvePodInstanceError::Substrate`] and propagates so teardown never skips
/// runtime stop or mandatory retire backup on an infra fault.
pub(in crate::controllers::substrate::kubernetes) fn delete_can_skip_runtime_cleanup(
    err: &ResolvePodInstanceError,
) -> bool {
    match err {
        ResolvePodInstanceError::NoReachableRuntime { .. } => true,
        ResolvePodInstanceError::Substrate(_)
        | ResolvePodInstanceError::InFlightExecution { .. }
        | ResolvePodInstanceError::FenceLost { .. } => false,
    }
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

/// Shared marker embedded in Kubernetes apiserver read/throttling errors so
/// [`is_nodemgr_unreachable`] distinguishes apiserver `Unavailable` / `Timeout`
/// errors from node-manager gRPC transport outages without relying on ad-hoc
/// prose at each call site.
pub(in crate::controllers::substrate::kubernetes) const KUBE_API_ERROR_MARKER: &str =
    "Kubernetes API";

pub(in crate::controllers::substrate::kubernetes) fn kube_api_unavailable(
    error_context: &str,
    detail: impl std::fmt::Display,
) -> SubstrateError {
    SubstrateError::Unavailable {
        message: format!("{error_context}: {KUBE_API_ERROR_MARKER} {detail}"),
    }
}

pub(in crate::controllers::substrate::kubernetes) fn kube_api_transient_timeout(
    operation: &str,
    throttled: bool,
    err: impl std::fmt::Display,
) -> SubstrateError {
    let message = if throttled {
        format!("{operation}: {KUBE_API_ERROR_MARKER} throttling: {err}")
    } else {
        format!("{operation}: transient {KUBE_API_ERROR_MARKER} failure: {err}")
    };
    SubstrateError::Timeout {
        message,
        phase: None,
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
        SubstrateError::Unavailable { message } | SubstrateError::Timeout { message, .. } => {
            message
        }
        _ => return false,
    };
    let m = message.to_ascii_lowercase();
    let kube_api_marker = KUBE_API_ERROR_MARKER.to_ascii_lowercase();
    if m.contains(kube_api_marker.as_str()) {
        return false;
    }
    // Specific tonic transport phrases — avoids spurious matches on
    // unrelated words containing the "connect" substring ("reconnect",
    // "interconnect", arbitrary uses of "connection").
    m.contains("unavailable")
        || m.contains("transport")
        || m.contains("connect error")
        || m.contains("connection refused")
}
