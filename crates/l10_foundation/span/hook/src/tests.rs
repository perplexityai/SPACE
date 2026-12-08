use super::*;

/// Spans are disabled, and declare nothing, without a subscriber.
fn with_subscriber(test: impl FnOnce()) {
    tracing::subscriber::with_default(tracing_subscriber::registry(), test);
}

fn server_values() -> GrpcServerSpanValues<'static> {
    GrpcServerSpanValues {
        otel_name: "test.Service/Call",
        rpc_service: "test.Service",
        rpc_method: "Call",
        path: "/test.Service/Call",
        server_service: "test-server",
        client_service: "test-client",
        peer_uid: 1,
        peer_gid: 2,
        peer_pid: 3,
        request_id: "test-request",
    }
}

#[test]
fn a_closure_makes_spans_and_undeclared_fields_names_what_it_lacks() {
    fn layer_span<S: for<'a> MakeRequestSpan<GrpcServerSpanValues<'a>>>(
        make_span: &S,
    ) -> tracing::Span {
        make_span.make_span(&server_values())
    }

    with_subscriber(|| {
        let bare = |values: &GrpcServerSpanValues<'_>| tracing::info_span!("grpc.server", otel.name = %values.otel_name, grpc.message = tracing::field::Empty);
        let span = layer_span(&bare);
        assert_eq!(
            undeclared_fields(&span, GRPC_SERVER_RECORDED_FIELDS),
            [
                "otel.status_code",
                "otel.status_description",
                "rpc.grpc.status_code",
                "grpc.error_source",
                "failure_origin",
                "failure_reason",
            ]
        );
    });
}

#[test]
fn a_span_with_no_metadata_declares_nothing() {
    assert_eq!(
        undeclared_fields(&tracing::Span::none(), &["request_id"]),
        ["request_id"]
    );
}
