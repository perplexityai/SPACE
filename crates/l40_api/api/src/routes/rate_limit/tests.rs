use axum::http::Method;

use super::{UNMATCHED_ROUTE, resource_name};

#[test]
fn requests_are_keyed_by_their_datadog_resource_name() {
    for (method, raw, matched, expected) in [
        (
            Method::POST,
            "/v2/sandboxes/abc/connect",
            "/v2/sandboxes/{sandboxID}/connect",
            "post_/v2/sandboxes/_sandboxid_/connect",
        ),
        (
            Method::POST,
            "/e2b/api/sandboxes/abc/resume",
            "/e2b/api/sandboxes/{sandboxID}/resume",
            "post_/e2b/api/sandboxes/_sandboxid_/resume",
        ),
        (
            Method::POST,
            "/v1/sandboxes",
            "/v1/sandboxes",
            "post_/v1/sandboxes",
        ),
        // A native action keeps its verb, as on the span.
        (
            Method::POST,
            "/v1/sandboxes/sbx_1:wake",
            "/v1/sandboxes/{sandbox_id}",
            "post_/v1/sandboxes/_sandbox_id_:wake",
        ),
        (
            Method::POST,
            "/api/v1/sandboxes/sbx_1:restore",
            "/api/v1/sandboxes/{sandbox_id}",
            "post_/api/v1/sandboxes/_sandbox_id_:restore",
        ),
    ] {
        assert_eq!(
            resource_name(&method, raw, Some(matched)),
            expected,
            "{raw}"
        );
    }
}

#[test]
fn an_unmatched_request_never_keys_by_its_raw_path() {
    assert_eq!(
        resource_name(&Method::GET, "/no/such/route/123", None),
        UNMATCHED_ROUTE
    );
}
