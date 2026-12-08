use std::time::Duration;

use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use http_body_util::BodyExt as _;
use pplx_space_request_rate_limit::RateLimited;

use super::{UNMATCHED_ROUTE, refused_response, resource_name};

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
        // HEAD runs the GET handler and spends its bucket.
        (
            Method::HEAD,
            "/v1/sandboxes",
            "/v1/sandboxes",
            "get_/v1/sandboxes",
        ),
        // Invented methods share one bucket, whatever their spelling.
        (
            Method::from_bytes(b"FROBNICATE").expect("method"),
            "/v1/sandboxes",
            "/v1/sandboxes",
            "other_/v1/sandboxes",
        ),
        (
            Method::from_bytes(b"post").expect("method"),
            "/v1/sandboxes",
            "/v1/sandboxes",
            "other_/v1/sandboxes",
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

/// A native refusal never reaches the native routes' request-id layer, yet
/// carries the id it would have given: the caller's, else a fresh one, on
/// both the header and the envelope.
#[tokio::test]
async fn a_native_refusal_carries_its_request_id() {
    let refused = || RateLimited {
        retry_after: Duration::from_secs(1),
    };
    let mut supplied = HeaderMap::new();
    supplied.insert("x-request-id", HeaderValue::from_static("req_caller-1"));
    for (headers, expected) in [(supplied, Some("req_caller-1")), (HeaderMap::new(), None)] {
        let response = refused_response(&headers, "/v1/sandboxes/sbx_1:wake", refused());
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        let header = response
            .headers()
            .get("x-request-id")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
            .expect("x-request-id");
        let body = response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(body["request_id"], header.as_str(), "{body}");
        match expected {
            Some(expected) => assert_eq!(header, expected),
            None => assert!(header.starts_with("req_"), "{header}"),
        }
    }
}
