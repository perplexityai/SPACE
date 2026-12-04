//! The spans SPACE's request trace layers open: each declares the layer's
//! values and recorded fields together with the fields SPACE code records on
//! a request's span, such as the sandbox a request is for.
//!
//! Each is a [`MakeRequestSpan`] a layer from `pplx-space-span-hook` takes.
//! Its `target` is set explicitly, to the value trace filters and exporters
//! already select these spans by.

use pplx_space_span_hook::{GrpcServerSpanValues, MakeRequestSpan};

/// The `grpc.server` span of SPACE's gRPC servers.
#[derive(Clone, Copy, Debug, Default)]
pub struct GrpcServerSpan;

impl<'a> MakeRequestSpan<GrpcServerSpanValues<'a>> for GrpcServerSpan {
    fn make_span(&self, values: &GrpcServerSpanValues<'a>) -> tracing::Span {
        tracing::info_span!(
            target: "pplx_space_grpc_server::grpc_trace",
            "grpc.server",
            sandbox_id = tracing::field::Empty,
            sandbox_port = tracing::field::Empty,
            route_generation = tracing::field::Empty,
            execution_generation = tracing::field::Empty,
            current_node_id = tracing::field::Empty,
            traceparent = tracing::field::Empty,
            failure_origin = tracing::field::Empty,
            failure_reason = tracing::field::Empty,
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
            rpc.client.peer_principal = tracing::field::Empty,
            grpc.request.params = tracing::field::Empty,
            grpc.request.params_bytes = tracing::field::Empty,
            grpc.request.params_truncated = tracing::field::Empty,
            grpc.message = tracing::field::Empty,
            grpc.response.outcome = tracing::field::Empty,
            grpc.response.reason = tracing::field::Empty,
            grpc.error_source = tracing::field::Empty,
            rpc.grpc.status_code = tracing::field::Empty,
            request_id = %values.request_id,
        )
    }
}
