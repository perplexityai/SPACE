//! A hook through which a request trace layer has its caller declare the span
//! it opens for each request, in the style of tower-http's `MakeSpan`.
//!
//! `tracing` fixes a span's field names where `info_span!` is written, so a
//! layer that wants its caller's fields on its spans cannot declare them
//! itself. Instead the layer computes its values for the request (the RPC
//! path, the peer, the request id) into one of the values structs here and
//! hands them to a [`MakeRequestSpan`], which declares the span. The layer
//! keeps every other decision: whether a request gets a span at all, the
//! span's parent, and what it records once the response arrives.
//!
//! A layer records its own fields on the span by name, so a span maker must
//! declare each of them or the layer's `record` has no effect:
//! [`GRPC_SERVER_RECORDED_FIELDS`], [`GRPC_CLIENT_RECORDED_FIELDS`] and
//! [`HTTP_SERVER_RECORDED_FIELDS`] list them, and [`undeclared_fields`] checks
//! a span against a list. The `generic_*` constructors, for a caller with no
//! fields of its own, declare a layer's values and recorded fields, the
//! span's fixed attributes (`otel.kind`, `operation.name`, and `rpc.system`
//! on the gRPC spans), and, on the HTTP span, `otel.status_description` for a
//! handler to record an error message in.

use std::fmt::Debug;

/// Declares the span a request trace layer opens, from the values the layer
/// computed for the request.
pub trait MakeRequestSpan<V: ?Sized>: Clone + Send + Sync + 'static {
    fn make_span(&self, values: &V) -> tracing::Span;
}

impl<V: ?Sized, F> MakeRequestSpan<V> for F
where
    F: Fn(&V) -> tracing::Span + Clone + Send + Sync + 'static,
{
    fn make_span(&self, values: &V) -> tracing::Span {
        self(values)
    }
}

/// What a gRPC server trace layer computed for one request.
#[derive(Clone, Copy, Debug)]
pub struct GrpcServerSpanValues<'a> {
    /// `<service>/<method>`.
    pub otel_name: &'a str,
    pub rpc_service: &'a str,
    pub rpc_method: &'a str,
    /// The request's full path, `/<service>/<method>`.
    pub path: &'a str,
    /// The name of the process serving the request.
    pub server_service: &'a str,
    /// The name the caller gave for itself.
    pub client_service: &'a str,
    /// The local peer's credentials, 0 when the transport has none. The
    /// types are the credentials' own: recorded as they are, the uid and gid
    /// take `tracing`'s u64 visit and the pid its i64 visit.
    pub peer_uid: u32,
    pub peer_gid: u32,
    pub peer_pid: i32,
    pub request_id: &'a str,
}

/// What a gRPC client trace layer computed for one call.
#[derive(Clone, Copy, Debug)]
pub struct GrpcClientSpanValues<'a> {
    /// `<service>/<method>`.
    pub otel_name: &'a str,
    pub rpc_service: &'a str,
    pub rpc_method: &'a str,
    /// The call's full path, `/<service>/<method>`.
    pub path: &'a str,
    /// The name of the calling process.
    pub client_service: &'a str,
    /// Whether the layer treats a NOT_FOUND answer on this path as expected.
    pub not_found_expected: bool,
    /// Whether the layer treats application statuses on this path as expected.
    pub application_statuses_expected: bool,
    /// The status code the caller marked this one call as expecting, if the
    /// layer honours the mark.
    pub expected_status: Option<&'a dyn Debug>,
}

/// What an HTTP server trace layer computed for one request.
#[derive(Clone, Copy, Debug)]
pub struct HttpServerSpanValues<'a> {
    pub method: &'a str,
    /// `<method> <route>`.
    pub resource: &'a str,
    pub route: &'a str,
    pub path: &'a str,
}

/// The fields a gRPC server trace layer records on its span. The layer
/// records them in `crates/l40_api/grpc/server/src/grpc_trace.rs`, and
/// `failure_origin` and `failure_reason` through the guest-status helper in
/// `crates/l10_foundation/common/grpc/transport/src/guest_outcome.rs`.
///
/// Fields recorded on the span from outside the layer are not in this list,
/// such as `rpc.client.peer_principal`, which the UDS peer authorizer in
/// `crates/l10_foundation/uds/peer/auth/src/lib.rs` records on the current
/// span. A span maker for a service that authorizes its peers must declare
/// them too; [`generic_grpc_server_span`] does not.
pub const GRPC_SERVER_RECORDED_FIELDS: &[&str] = &[
    "otel.status_code",
    "otel.status_description",
    "rpc.grpc.status_code",
    "grpc.message",
    "grpc.error_source",
    "failure_origin",
    "failure_reason",
];

/// The fields a gRPC client trace layer records on its span, which a span
/// maker must declare to keep the client span as it is. The layer records
/// them in `crates/l10_foundation/common/grpc/transport/src/trace.rs`, and
/// `failure_origin` and `failure_reason` through the guest-status helper in
/// `crates/l10_foundation/common/grpc/transport/src/guest_outcome.rs`. The
/// layer also records `grpc.message`, which the client span does not declare,
/// so that record is dropped; declaring it is a separate change.
pub const GRPC_CLIENT_RECORDED_FIELDS: &[&str] = &[
    "otel.status_code",
    "otel.status_description",
    "rpc.grpc.status_code",
    "failure_origin",
    "failure_reason",
    "untraced_caller",
];

/// The fields an HTTP server trace layer records on its span. The layer
/// records them in `crates/l10_foundation/http/server/src/http_trace.rs`.
pub const HTTP_SERVER_RECORDED_FIELDS: &[&str] = &[
    "request_id",
    "http.response.status_code",
    "http.status_code",
    "otel.status_code",
];

/// The names in `fields` that `span` does not declare. A span with no
/// metadata (for example `Span::none()`) declares nothing, so every name is
/// returned for it.
pub fn undeclared_fields<'n>(span: &tracing::Span, fields: &[&'n str]) -> Vec<&'n str> {
    let declared = span.metadata().map(|metadata| metadata.fields());
    fields
        .iter()
        .copied()
        .filter(|name| declared.is_none_or(|declared| declared.field(name).is_none()))
        .collect()
}

/// A `grpc.server` span with a gRPC server layer's values and recorded
/// fields.
pub fn generic_grpc_server_span(values: &GrpcServerSpanValues<'_>) -> tracing::Span {
    tracing::info_span!(
        "grpc.server",
        otel.kind = "server",
        otel.name = %values.otel_name,
        otel.status_code = tracing::field::Empty,
        otel.status_description = tracing::field::Empty,
        "operation.name" = "grpc.server",
        rpc.system = "grpc",
        rpc.service = %values.rpc_service,
        rpc.method = %values.rpc_method,
        rpc.path = %values.path,
        rpc.server.service = %values.server_service,
        rpc.client.service = %values.client_service,
        rpc.client.peer_uid = values.peer_uid,
        rpc.client.peer_gid = values.peer_gid,
        rpc.client.peer_pid = values.peer_pid,
        grpc.message = tracing::field::Empty,
        grpc.error_source = tracing::field::Empty,
        rpc.grpc.status_code = tracing::field::Empty,
        failure_origin = tracing::field::Empty,
        failure_reason = tracing::field::Empty,
        request_id = %values.request_id,
    )
}

/// A `grpc.client` span with a gRPC client layer's values and recorded
/// fields. It does not record the expectations in `values`, which name no
/// field of their own here.
pub fn generic_grpc_client_span(values: &GrpcClientSpanValues<'_>) -> tracing::Span {
    tracing::info_span!(
        "grpc.client",
        otel.kind = "client",
        otel.name = %values.otel_name,
        otel.status_code = tracing::field::Empty,
        otel.status_description = tracing::field::Empty,
        "operation.name" = "grpc.client",
        rpc.system = "grpc",
        rpc.service = %values.rpc_service,
        rpc.method = %values.rpc_method,
        rpc.path = %values.path,
        rpc.client.service = %values.client_service,
        rpc.grpc.status_code = tracing::field::Empty,
        failure_origin = tracing::field::Empty,
        failure_reason = tracing::field::Empty,
        untraced_caller = tracing::field::Empty,
    )
}

/// An `http.server` span with an HTTP server layer's values and recorded
/// fields.
pub fn generic_http_server_span(values: &HttpServerSpanValues<'_>) -> tracing::Span {
    tracing::info_span!(
        "http.server",
        otel.kind = "server",
        otel.name = %values.resource,
        otel.status_code = tracing::field::Empty,
        otel.status_description = tracing::field::Empty,
        "operation.name" = "http.server",
        http.request.method = %values.method,
        http.method = %values.method,
        http.route = %values.route,
        url.path = %values.path,
        http.target = %values.path,
        request_id = tracing::field::Empty,
        http.response.status_code = tracing::field::Empty,
        http.status_code = tracing::field::Empty,
    )
}

#[cfg(test)]
mod tests;
