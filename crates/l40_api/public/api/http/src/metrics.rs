use std::fmt;

use pplx_space_metrics_emit::{counter, metric_vocabulary, tag};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResponseOrigin {
    /// The request was rejected before SPACE accepted it as valid work.
    Client,
    /// The public API service itself failed before reaching another SPACE layer.
    Api,
    /// The data-plane service itself failed before reaching another SPACE layer.
    DataPlane,
    /// Cluster/control-plane route, lifecycle, or authorization lookup failed.
    Cluster,
    /// The target node or node-api backend could not complete the request.
    Node,
    /// Node-api reached spaced, but spaced or the guest bridge returned failure.
    Spaced,
    /// SPACE proxied successfully far enough to return sandbox application traffic.
    SandboxTraffic,
}

impl ResponseOrigin {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Client => "client",
            Self::Api => "api",
            Self::DataPlane => "data_plane",
            Self::Cluster => "cluster",
            Self::Node => "node",
            Self::Spaced => "spaced",
            Self::SandboxTraffic => "sandbox_traffic",
        }
    }
}

impl fmt::Display for ResponseOrigin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResponseKind {
    /// Request was rejected by a local capacity or concurrency gate.
    Admission,
    /// Authentication or authorization failed at the request boundary.
    Auth,
    /// Backend returned a structured status after accepting the RPC.
    BackendStatus,
    /// Backend or sandbox-service transport failed before a reliable status was returned.
    BackendTransport,
    /// SPACE hit an invariant violation or unexpected internal error.
    Internal,
    /// SPACE returned an HTTP status produced by proxied sandbox traffic.
    ProxiedStatus,
    /// Cluster route lookup failed before a usable route was returned.
    RouteResolution,
    /// Cluster route lookup succeeded but no usable backend route was available.
    RouteUnavailable,
    /// Route or runtime exists but is still converging and should be retried.
    RouteNotReady,
    /// A bounded SPACE-layer operation exceeded its request budget.
    Timeout,
    /// The request shape or parameters were invalid.
    Validation,
}

impl ResponseKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Admission => "admission",
            Self::Auth => "auth",
            Self::BackendStatus => "backend_status",
            Self::BackendTransport => "backend_transport",
            Self::Internal => "internal",
            Self::ProxiedStatus => "proxied_status",
            Self::RouteResolution => "route_resolution",
            Self::RouteUnavailable => "route_unavailable",
            Self::RouteNotReady => "route_not_ready",
            Self::Timeout => "timeout",
            Self::Validation => "validation",
        }
    }
}

impl fmt::Display for ResponseKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

metric_vocabulary!(
    /// Why a request was refused with a 4xx, as far as SPACE can tell from
    /// structured signals: the gRPC code and reason metadata a hop or the
    /// guest returned, the errno a guest filesystem call failed with, or the
    /// precondition the API checked itself. A closed set, so it can tag
    /// metrics and spans: it never carries a path, an ID or a message.
    /// [`ErrorReason::Other`] is every 4xx none of the rest names.
    ErrorReason {
        /// The guest path is a directory where a file is needed (EISDIR).
        PathIsDirectory => "path_is_directory",
        /// A guest path, or a component of it, is not a directory where one
        /// is needed (ENOTDIR, or a parent that exists as a file).
        NotADirectory => "not_a_directory",
        /// The guest directory still has entries (ENOTEMPTY).
        NotEmpty => "not_empty",
        /// A guest rename crosses filesystems (EXDEV).
        CrossDevice => "cross_device",
        /// Resolving the guest path met a symlink loop (ELOOP).
        SymlinkLoop => "symlink_loop",
        /// The guest kernel cannot execute the file's format (ENOEXEC).
        ExecFormat => "exec_format",
        /// The guest path is a FIFO, terminal or socket, which cannot be
        /// read as a file.
        PathRefused => "path_refused",
        /// Another guest process holds the file open or locked.
        FileInUse => "file_in_use",
        /// The sandbox's disk or quota is full (ENOSPC, EDQUOT).
        StorageFull => "storage_full",
        /// The guest no longer holds the idempotency record the retry names.
        IdempotencyKeyExpired => "idempotency_key_expired",
        /// The guest refused a mutation sent without an idempotency key.
        IdempotencyKeyRequired => "idempotency_key_required",
        /// An earlier attempt with the same idempotency key was interrupted,
        /// so its effect is unknown.
        OutcomeUnknown => "outcome_unknown",
        /// Input for a process whose stdin is not enabled or is closed.
        ProcessInputClosed => "process_input_closed",
        /// A terminal operation on a process without a PTY.
        ProcessNotPty => "process_not_pty",
        /// A repeated process start whose process the guest no longer holds.
        ProcessReplayExpired => "process_replay_expired",
        /// A generation the request was conditioned on no longer matches:
        /// an `If-Match` network policy generation, or the execution a
        /// timeout update observed.
        GenerationMismatch => "generation_mismatch",
        /// The sandbox's lifecycle policy changed while a timeout update
        /// was applying.
        LifecyclePolicyChanged => "lifecycle_policy_changed",
        /// A timeout update for a sandbox whose lifecycle policy is not a
        /// single access-idle rule.
        LifecyclePolicyUnsupported => "lifecycle_policy_unsupported",
        /// The sandbox is deleting, deleted, failed, stopping or stopped.
        SandboxTerminal => "sandbox_terminal",
        /// The sandbox is at rest and the request may not wake it.
        SandboxNotRunning => "sandbox_not_running",
        /// Any other 4xx.
        Other => "other",
    }
);

impl ErrorReason {
    /// The reason a response with `status` reports: `reason`, or
    /// [`ErrorReason::Other`] when none is known, for a 4xx; nothing for
    /// any other status.
    pub fn for_response(status: u16, reason: Option<Self>) -> Option<Self> {
        (400..500)
            .contains(&status)
            .then(|| reason.unwrap_or(Self::Other))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DataPlaneResponseSurface {
    Ecw,
    Native,
}

impl DataPlaneResponseSurface {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ecw => "ecw",
            Self::Native => "native",
        }
    }
}

impl fmt::Display for DataPlaneResponseSurface {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

pub fn data_plane(
    surface: DataPlaneResponseSurface,
    origin: ResponseOrigin,
    kind: ResponseKind,
    http_status: u16,
) {
    counter(
        "data_plane.response",
        1,
        &[
            tag("surface", surface.as_str()),
            tag("origin", origin.as_str()),
            tag("kind", kind.as_str()),
            tag("http_status", http_status.to_string()),
        ],
    );
}

/// One Native public API error response. A 4xx also carries `error_reason`
/// ([`ErrorReason::for_response`]).
pub fn public_api(
    origin: ResponseOrigin,
    kind: ResponseKind,
    http_status: u16,
    error_reason: Option<ErrorReason>,
) {
    let mut tags = vec![
        tag("origin", origin.as_str()),
        tag("kind", kind.as_str()),
        tag("http_status", http_status.to_string()),
    ];
    if let Some(error_reason) = ErrorReason::for_response(http_status, error_reason) {
        tags.push(tag("error_reason", error_reason));
    }
    counter("public_api.response", 1, &tags);
}

pub fn ecw_api(origin: ResponseOrigin, kind: ResponseKind, http_status: u16) {
    counter(
        "ecw_api.response",
        1,
        &[
            tag("origin", origin.as_str()),
            tag("kind", kind.as_str()),
            tag("http_status", http_status.to_string()),
        ],
    );
}
