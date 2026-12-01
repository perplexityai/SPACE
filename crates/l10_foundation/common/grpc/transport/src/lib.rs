//! Shared gRPC client retry helpers for SPACE services.
//!
//! This crate is intentionally conservative: it retries only short,
//! idempotent unary calls or connection establishment. Callers must not wrap
//! effectful RPCs unless the server operation is idempotent by request content
//! or by an explicit idempotency key.
//!
//! Primitive selection:
//!
//! * Use [`GrpcClient`] for long-lived generated tonic clients that should
//!   cache a fully configured client between calls. Its connect closure should
//!   build the client once, including any tracing/auth layers, without its own
//!   retry loop; [`GrpcClient`] owns one retry budget across connect and RPC.
//! * Use [`retry_grpc_status_with_context`] for a one-shot replay-safe RPC. If
//!   the closure opens a channel, use a single non-retrying connect attempt and
//!   return `Status::unavailable` on connect failure so the outer retry budget
//!   remains the only budget for the logical request.
//! * Use [`connect_uds_channel_lazy`] for a cached Unix-socket channel that must
//!   reconnect after the local server replaces its socket. Pair replay-safe
//!   calls with [`retry_grpc_status_with_context`] to cover the replacement gap.
//! * Use [`connect_uds_channel_with_retrying_redials`] for a connected
//!   Unix-socket channel whose calls should wait out a local server restart:
//!   its redials retry under the connect policy, for every RPC, since a failed
//!   dial sends nothing.
//! * Use [`RotatingChannel`] in place of a `tonic::transport::Channel` for any
//!   long-lived client of a multi-replica TCP service. Retiring its connection
//!   on an age is what stops a ClusterIP from pinning the client to whichever
//!   pod it first dialed.
//! * Use [`connect_tcp_channel_with_retry`] or
//!   [`connect_uds_channel_with_retry`] when the caller only wants to buffer
//!   initial channel establishment and will not also retry the same RPC.

/// HTTP/2 frame size SPACE peers advertise, so a 64 KiB file chunk travels as
/// one DATA frame instead of five.
pub const BULK_HTTP2_MAX_FRAME_SIZE: u32 = 256 * 1024;

/// HTTP/2 connection window for a shared client connection that carries many
/// callers' streams at once: 16 default-sized (2 MiB) stream windows, so
/// concurrent calls share a larger buffer than hyper's 5 MiB default. It bounds
/// the response data one connection can buffer; each stream's share stays within
/// its stream window.
pub const MULTIPLEXED_CONNECTION_WINDOW_BYTES: u32 = 32 * 1024 * 1024;

mod active_requests;
mod client;
mod connect;
mod connection_watch;
mod context;
mod deadline;
mod forward;
mod guest_outcome;
pub use guest_outcome::{record_guest_service_outcome, record_guest_service_status};
mod idempotency;
pub use connection_watch::ConnectionWatch;
mod policy;
mod preface;
pub use preface::PrefaceDeadline;
#[cfg(feature = "internal-tls")]
pub mod internal_transport;
mod queued_slots;
mod request_admission;
mod request_body;
mod retry;
mod rotate;
mod server;
mod status;
mod upload_body;
pub use upload_body::{UploadBody, UploadBodyClosed, UploadSender, upload_channel};
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;
mod trace;

pub use client::GrpcClient;
pub use connect::{
    ConnectPhaseError, TcpChannelError, TcpConnectError, TcpConnectRetry, TcpEndpointError,
    UdsConnectError, connect_tcp_channel, connect_tcp_channel_lazy, connect_tcp_channel_with_retry,
    connect_tcp_channel_with_retry_observed, connect_tcp_channel_with_retry_watched,
    connect_tcp_channel_with_retrying_redials, connect_uds_channel, connect_uds_channel_lazy,
    connect_uds_channel_with_endpoint, connect_uds_channel_with_endpoint_with_retry,
    connect_uds_channel_with_retry, connect_uds_channel_with_retrying_redials,
    retrying_redial_bound,
};
pub use context::GrpcRetryContext;
#[doc(hidden)]
pub use idempotency::generated_idempotency_key_string;
pub use policy::{
    DEFAULT_GRPC_CONNECT_RETRY_POLICY, DEFAULT_LOCAL_GRPC_RETRY_POLICY,
    DEFAULT_TCP_GRPC_CONNECT_RETRY_POLICY, GrpcRetryPolicy,
};
pub use queued_slots::{QueuedSlotWait, QueuedSlots, SlotRequest};
pub use request_admission::{RequestAdmission, RequestLifetime, RequestPermit, WeakRequestPermit};
pub use request_body::PreserveInputErrors;
pub use retry::{
    ClientConnectFailureCause, client_connect_failure_cause, is_client_connect_failure,
    is_client_transport_failure, is_temporary_tcp_failure, retry_grpc_status_with_context,
    retry_grpc_status_with_context_if, should_reconnect_status,
};
pub use rotate::{RotatingChannel, max_connection_age_from_env};
pub use server::{GrpcServer, grpc_server_builder};
pub use status::{
    DESIRED_STATE_APPLY_TERMINAL_METADATA, GuestCapability, GuestCapabilityUnsupported,
    GuestServiceUnavailable, RETRY_AFTER_MS_METADATA, RateLimited, RetryableNotReady,
    SANDBOX_SERVICE_ROUTE_ERROR_METADATA, SANDBOX_STATE_METADATA, SandboxServiceRouteNotReady,
    UdsPerSandboxLimitExceeded, guest_capability_unsupported_status, guest_service_connect_status,
    is_desired_state_apply_terminal, is_guest_path_not_found, is_refused_before_start,
    is_terminal_guest_process_error, mark_desired_state_apply_terminal, mark_guest_path_not_found,
    mark_guest_process_error, mark_sandbox_not_running, rate_limited_status, refused_before_start,
    retry_after, sandbox_not_running_state, sandbox_service_route_not_ready_status,
    uds_per_sandbox_limit_exceeded_status, with_retry_after,
};
pub use trace::{
    CLIENT_SERVICE_METADATA_KEY, ClientSpanFields, ExpectedConnectFailure, ExpectedGrpcStatus,
    GrpcClientTrace, RecordClientSpan, RetriedOnTransportFailure, current_service_name,
    is_untraced_grpc_path, set_current_service_name, trace_grpc_client_transport,
};
