use std::time::Duration;

use super::{ApiRateLimiter, refused_response, request_route, retry_after};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use http_body_util::BodyExt as _;
use pplx_space_request_rate_limits::{RateLimitMode, RequestRateLimitConfig};

#[test]
fn editor_offers_the_keys_charged_on_each_api_mount() {
    let routes = super::route_catalog();
    for (method, path, matched) in [
        (Method::GET, "/sandboxes/abc", "/sandboxes/{sandboxID}"),
        (
            Method::GET,
            "/v1/sandboxes/sbx_1",
            "/v1/sandboxes/{sandbox_id}",
        ),
        (
            Method::POST,
            "/api/v1/sandboxes/sbx_1:wake",
            "/api/v1/sandboxes/{sandbox_id}",
        ),
        (
            Method::POST,
            "/e2b/api/v2/sandboxes/abc/connect",
            "/e2b/api/v2/sandboxes/{sandboxID}/connect",
        ),
        (
            Method::PUT,
            "/v1/internal/e2b-files/t/h",
            "/v1/internal/e2b-files/{templateID}/{filesHash}",
        ),
    ] {
        let key = request_route(&method, path, Some(matched)).expect("matched route");
        assert!(routes.contains(&key), "missing {key}");
    }
    assert!(!routes.iter().any(|key| key.contains("/v1/sessions/")));
    assert!(!routes.iter().any(|key| key.ends_with("/v1/volumes")));
}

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
        // An encoded `:` reaches the same action handler, so it is charged
        // to the same action bucket.
        (
            Method::POST,
            "/v1/sandboxes/sbx_1%3Awake",
            "/v1/sandboxes/{sandbox_id}",
            "POST /v1/sandboxes/{sandbox_id}:wake",
        ),
        (
            Method::POST,
            "/api/v1/sandboxes/sbx_1%3arestore",
            "/api/v1/sandboxes/{sandbox_id}",
            "POST /api/v1/sandboxes/{sandbox_id}:restore",
        ),
        (
            Method::HEAD,
            "/v1/sandboxes",
            "/v1/sandboxes",
            "HEAD /v1/sandboxes",
        ),
        // Extension methods share one key per route.
        (
            Method::from_bytes(b"ZZZ").expect("method"),
            "/v1/sandboxes",
            "/v1/sandboxes",
            "_OTHER /v1/sandboxes",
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

/// A native refusal never reaches the native routes' request-id layer, yet
/// carries the id it would have given: the caller's, else a fresh one, on
/// both the header and the envelope.
#[tokio::test]
async fn a_native_refusal_carries_its_request_id() {
    let mut supplied = HeaderMap::new();
    supplied.insert("x-request-id", HeaderValue::from_static("req_caller-1"));
    for (headers, expected) in [(supplied, Some("req_caller-1")), (HeaderMap::new(), None)] {
        let response =
            refused_response(&headers, "/v1/sandboxes/sbx_1:wake", Duration::from_secs(1));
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

/// ECW's template file upload callback is refused in ECW's shape, a numeric
/// `code` and a `message`, on its `/e2b/api` mount and on a dedicated host,
/// though its path starts `v1` like a native route's.
#[tokio::test]
async fn an_ecw_upload_refusal_keeps_the_ecw_shape() {
    for path in [
        "/e2b/api/v1/internal/e2b-files/tmpl_1/hash_1",
        "/v1/internal/e2b-files/tmpl_1/hash_1",
    ] {
        let response = refused_response(&HeaderMap::new(), path, Duration::from_secs(1));
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS, "{path}");
        assert!(response.headers().get("x-request-id").is_none(), "{path}");
        let body = response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(body["code"], 429, "{path}: {body}");
        assert!(body["message"].is_string(), "{path}: {body}");
        assert!(body.get("request_id").is_none(), "{path}: {body}");
    }
}

/// `Retry-After` is the bucket's wait in whole seconds, rounded up, from 1
/// to 3600.
#[test]
fn retry_after_rounds_the_wait_up_to_whole_seconds() {
    for (wait, expected) in [
        (Duration::ZERO, 1),
        (Duration::from_millis(10), 1),
        (Duration::from_millis(1500), 2),
        (Duration::from_secs(2), 2),
        (Duration::from_secs(10_000), 3600),
        (Duration::MAX, 3600),
    ] {
        assert_eq!(retry_after(wait), Duration::from_secs(expected), "{wait:?}");
    }
}

/// Off, or on without a store, is no limiter at all, and builds no store
/// client.
#[test]
fn a_config_that_cannot_limit_builds_no_limiter() {
    for config in [
        RequestRateLimitConfig::default(),
        RequestRateLimitConfig {
            mode: RateLimitMode::Off,
            store_url: Some("redis://unused:6379".to_owned()),
            ..RequestRateLimitConfig::default()
        },
        RequestRateLimitConfig {
            mode: RateLimitMode::Enforce,
            store_url: None,
            ..RequestRateLimitConfig::default()
        },
    ] {
        let limiter = ApiRateLimiter::from_config(config.clone()).expect("limiter");
        assert!(limiter.inner.is_none(), "{config:?}");
    }
}

#[test]
fn a_store_url_that_does_not_parse_fails() {
    let error = ApiRateLimiter::from_config(RequestRateLimitConfig {
        mode: RateLimitMode::Observe,
        store_url: Some("not a url".to_owned()),
        ..RequestRateLimitConfig::default()
    })
    .err()
    .expect("bad url");
    assert!(error.starts_with("SPACE_SHARED_VALKEY_URL: "), "{error}");
}
