use std::time::Duration;

use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use http_body_util::BodyExt as _;
use pplx_space_request_rate_limit::RateLimited;

use pplx_space_request_rate_limit::SandboxId;

use pplx_space_request_rate_limit::CallerKey;

use super::{refused_response, request_caller, request_route, request_sandbox_id};

#[test]
fn requests_are_keyed_by_their_span_http_route() {
    for (method, raw, matched, expected) in [
        (
            Method::POST,
            "/v2/sandboxes/abc/connect",
            "/v2/sandboxes/{sandboxID}/connect",
            "POST /v2/sandboxes/{sandboxID}/connect",
        ),
        (
            Method::POST,
            "/e2b/api/sandboxes/abc/resume",
            "/e2b/api/sandboxes/{sandboxID}/resume",
            "POST /e2b/api/sandboxes/{sandboxID}/resume",
        ),
        (
            Method::POST,
            "/v1/sandboxes",
            "/v1/sandboxes",
            "POST /v1/sandboxes",
        ),
        // A native action keeps its verb, as on the span.
        (
            Method::POST,
            "/v1/sandboxes/sbx_1:wake",
            "/v1/sandboxes/{sandbox_id}",
            "POST /v1/sandboxes/{sandbox_id}:wake",
        ),
        (
            Method::POST,
            "/api/v1/sandboxes/sbx_1:restore",
            "/api/v1/sandboxes/{sandbox_id}",
            "POST /api/v1/sandboxes/{sandbox_id}:restore",
        ),
        // HEAD runs the GET handler and spends its bucket.
        (
            Method::HEAD,
            "/v1/sandboxes",
            "/v1/sandboxes",
            "GET /v1/sandboxes",
        ),
        // Invented methods share one bucket, whatever their spelling.
        (
            Method::from_bytes(b"FROBNICATE").expect("method"),
            "/v1/sandboxes",
            "/v1/sandboxes",
            "OTHER /v1/sandboxes",
        ),
        (
            Method::from_bytes(b"post").expect("method"),
            "/v1/sandboxes",
            "/v1/sandboxes",
            "OTHER /v1/sandboxes",
        ),
    ] {
        assert_eq!(
            request_route(&method, raw, Some(matched)).as_deref(),
            Some(expected),
            "{raw}"
        );
    }
}

#[test]
fn an_unmatched_request_has_no_route_key() {
    assert_eq!(
        request_route(&Method::GET, "/no/such/route/123", None),
        None
    );
}

/// A route that names a sandbox spends that sandbox's bucket, in either id
/// spelling; any other route, or a segment that is no id, names none.
#[test]
fn requests_name_the_sandbox_their_route_declares() {
    let id = SandboxId::new();
    let uuid = id.as_uuid();
    for (raw, matched, expected) in [
        (
            format!("/v2/sandboxes/{uuid}/connect"),
            "/v2/sandboxes/{sandboxID}/connect",
            Some(id),
        ),
        (
            format!("/v1/sandboxes/sbx_{uuid}:wake"),
            "/v1/sandboxes/{sandbox_id}",
            Some(id),
        ),
        (
            format!("/v1/sandboxes/sbx_{uuid}/commands"),
            "/v1/sandboxes/{sandbox_id}/commands",
            Some(id),
        ),
        ("/v1/sandboxes".to_owned(), "/v1/sandboxes", None),
        (
            "/v2/sandboxes/not-an-id/connect".to_owned(),
            "/v2/sandboxes/{sandboxID}/connect",
            None,
        ),
        (
            format!("/v1/operations/{uuid}"),
            "/v1/operations/{operation_id}",
            None,
        ),
    ] {
        assert_eq!(request_sandbox_id(&raw, Some(matched)), expected, "{raw}");
    }
    assert_eq!(
        request_sandbox_id(&format!("/v2/sandboxes/{uuid}/connect"), None),
        None
    );
}

/// The caller is the credential the path's auth checks, hashed: the API key
/// on ECW routes, the bearer token on native ones. No credential, or an
/// empty one, is anonymous.
#[test]
fn requests_are_charged_to_the_credential_they_present() {
    let headers = |pairs: &[(&'static str, &'static str)]| {
        let mut headers = HeaderMap::new();
        for (name, value) in pairs {
            headers.insert(*name, HeaderValue::from_static(value));
        }
        headers
    };
    let key = |credential| CallerKey::from_credential(credential);
    let both = headers(&[("x-api-key", "e2b_a"), ("authorization", "Bearer tok_b")]);
    // ECW routes are keyed by the x-api-key their auth checks, native and
    // console routes by the bearer token, whatever else the request sends.
    for ecw in [
        "/sandboxes",
        "/v2/sandboxes/abc/connect",
        "/e2b/api/sandboxes/abc/resume",
    ] {
        assert_eq!(request_caller(ecw, &both), key("e2b_a"), "{ecw}");
        assert_eq!(
            request_caller(ecw, &headers(&[("authorization", "Bearer tok_b")])),
            None,
            "{ecw}"
        );
    }
    for bearer in [
        "/v1/sandboxes",
        "/api/v1/sandboxes/sbx_1:wake",
        "/auth/v1/me",
        "/api/openapi-full.json",
    ] {
        assert_eq!(request_caller(bearer, &both), key("tok_b"), "{bearer}");
        assert_eq!(
            request_caller(bearer, &headers(&[("x-api-key", "e2b_a")])),
            None,
            "{bearer}"
        );
    }
    for anonymous in [
        headers(&[]),
        headers(&[("x-api-key", "")]),
        headers(&[("authorization", "Bearer ")]),
        headers(&[("authorization", "Basic dXNlcjpwYXNz")]),
    ] {
        assert_eq!(
            request_caller("/v1/sandboxes", &anonymous),
            None,
            "{anonymous:?}"
        );
        assert_eq!(
            request_caller("/sandboxes", &anonymous),
            None,
            "{anonymous:?}"
        );
    }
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
