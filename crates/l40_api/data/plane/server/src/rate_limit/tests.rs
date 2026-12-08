use axum::{
    body::Body,
    http::{HeaderMap, HeaderValue, Method, Request, StatusCode, header},
};
use http_body_util::BodyExt as _;
use pplx_space_request_rate_limit::{
    Bucket, CallerKey, LimitDimension, RateLimit, RateLimitKey, RateLimitMode, RateLimitRequest,
    RateLimitedService, RateLimits, RequestRateLimiter, RouteLimit, SERVICE_PORT_ROUTE,
};
use pplx_space_sandbox_admission_store::RequestRateBucket;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_test_env::TestResult;
use testcontainers::ContainerAsync;
use testcontainers_modules::redis::Redis;
use tower::ServiceExt as _;

use super::{request_caller, request_route, request_sandbox_id};
use crate::{DataPlaneHttpSpanMetadata, ECW_ENVD_PORT, EcwHostConfig, router};

const STAT: &str = "POST /filesystem.Filesystem/Stat";
const START: &str = "POST /process.Process/Start";
const ATTACH: &str = "GET /v1/sessions/{session_id}/attach";

fn metadata() -> DataPlaneHttpSpanMetadata {
    DataPlaneHttpSpanMetadata::new(std::sync::Arc::new(EcwHostConfig::from_env_value(Some(
        r#"[{"host":"example.test"}]"#,
    ))))
}

fn host(port: u32) -> HeaderMap {
    sandbox_host(port, SandboxId::new())
}

fn sandbox_host(port: u32, sandbox_id: SandboxId) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::HOST,
        HeaderValue::from_str(&format!("{port}-{sandbox_id}.example.test")).expect("host header"),
    );
    headers
}

/// An ECW sandbox host names its sandbox, for envd and service-port traffic
/// alike; a Native files route names it in its path. A Native session, or a
/// path segment that is no id, names none.
#[test]
fn requests_name_the_sandbox_they_target() {
    let hosts = metadata().ecw_hosts;
    let id = SandboxId::new();
    let uuid = id.as_uuid();
    for (headers, raw, matched, expected) in [
        (
            sandbox_host(ECW_ENVD_PORT, id),
            "/process.Process/Start".to_owned(),
            Some("/process.Process/Start"),
            Some(id),
        ),
        (
            sandbox_host(8080, id),
            "/anything".to_owned(),
            None,
            Some(id),
        ),
        (
            HeaderMap::new(),
            format!("/v1/sandboxes/sbx_{uuid}/files:read"),
            Some("/v1/sandboxes/{sandbox_id}/files:read"),
            Some(id),
        ),
        (
            HeaderMap::new(),
            format!("/api/v1/sandboxes/{uuid}/files:list"),
            Some("/api/v1/sandboxes/{sandbox_id}/files:list"),
            Some(id),
        ),
        (
            HeaderMap::new(),
            "/v1/sandboxes/nope/files:read".to_owned(),
            Some("/v1/sandboxes/{sandbox_id}/files:read"),
            None,
        ),
        (
            HeaderMap::new(),
            "/v1/sessions/ses_1/attach".to_owned(),
            Some("/v1/sessions/{session_id}/attach"),
            None,
        ),
    ] {
        assert_eq!(
            request_sandbox_id(&hosts, &headers, &raw, matched),
            expected,
            "{raw}"
        );
    }
}

#[test]
fn requests_are_keyed_by_their_span_http_route() {
    let metadata = metadata();
    for (method, headers, raw, matched, expected) in [
        // envd on an ECW sandbox host.
        (
            Method::POST,
            host(ECW_ENVD_PORT),
            "/filesystem.Filesystem/Stat",
            Some("/filesystem.Filesystem/Stat"),
            STAT,
        ),
        (
            Method::POST,
            host(ECW_ENVD_PORT),
            "/process.Process/Start",
            Some("/process.Process/Start"),
            START,
        ),
        (
            Method::GET,
            host(ECW_ENVD_PORT),
            "/files",
            Some("/files"),
            "GET /files",
        ),
        // HEAD runs the GET handler and spends its bucket; invented methods
        // share one.
        (
            Method::HEAD,
            host(ECW_ENVD_PORT),
            "/files",
            Some("/files"),
            "GET /files",
        ),
        (
            Method::from_bytes(b"FROBNICATE").expect("method"),
            host(ECW_ENVD_PORT),
            "/files",
            Some("/files"),
            "OTHER /files",
        ),
        // A Native session, by route template, never by session id.
        (
            Method::GET,
            HeaderMap::new(),
            "/v1/sessions/ses_1/attach",
            Some("/v1/sessions/{session_id}/attach"),
            ATTACH,
        ),
        // A sandbox's service port is one key whatever path it serves, even
        // one that matches a data-plane route.
        (
            Method::POST,
            host(8080),
            "/files",
            Some("/files"),
            SERVICE_PORT_ROUTE,
        ),
        (
            Method::GET,
            host(8080),
            "/anything/123",
            None,
            SERVICE_PORT_ROUTE,
        ),
    ] {
        assert_eq!(
            request_route(&metadata, &method, &headers, raw, matched).as_deref(),
            Some(expected),
            "{method} {raw}"
        );
    }
    // No route: no key, so the request is never limited.
    for headers in [HeaderMap::new(), host(ECW_ENVD_PORT)] {
        assert_eq!(
            request_route(
                &metadata,
                &Method::GET,
                &headers,
                "/no/such/route/123",
                None
            ),
            None
        );
    }
}

/// The caller is the one credential the request's auth checks: the traffic
/// access token for a sandbox's service port, the envd access token (else
/// the API key) for envd on an ECW sandbox host, the bearer token for
/// Native traffic. Other headers never change it.
#[test]
fn requests_are_charged_to_the_credential_their_auth_checks() {
    let hosts = metadata().ecw_hosts;
    let with = |mut headers: HeaderMap, pairs: &[(&'static str, &'static str)]| {
        for (name, value) in pairs {
            headers.insert(*name, HeaderValue::from_static(value));
        }
        headers
    };
    let key = |credential| CallerKey::from_credential(credential);
    let every = [
        ("x-api-key", "k"),
        ("authorization", "Bearer b"),
        ("x-access-token", "e"),
        ("e2b-traffic-access-token", "t"),
    ];
    let native = HeaderMap::new();
    for (headers, expected) in [
        (with(host(8080), &every), key("t")),
        (with(host(8080), &every[..3]), None),
        (with(host(ECW_ENVD_PORT), &every), key("e")),
        (
            with(host(ECW_ENVD_PORT), &[every[0], every[1], every[3]]),
            key("k"),
        ),
        (with(host(ECW_ENVD_PORT), &[every[1], every[3]]), None),
        (with(native.clone(), &every), key("b")),
        (with(native.clone(), &[every[0], every[2], every[3]]), None),
        (with(native.clone(), &[("authorization", "Bearer ")]), None),
        (with(host(ECW_ENVD_PORT), &[("x-access-token", "")]), None),
    ] {
        assert_eq!(request_caller(&hosts, &headers), expected, "{headers:?}");
    }
}

/// A router whose limiter gives every endpoint one token, in a bucket scope
/// of its own with `spent` already taken, or `None` without a test Redis.
async fn router_with_spent_limits(
    mode: RateLimitMode,
    scope: &str,
    spent: &[&str],
) -> TestResult<Option<(Option<ContainerAsync<Redis>>, axum::Router)>> {
    router_with_limits(mode, LimitDimension::Cluster, scope, spent).await
}

/// [`router_with_spent_limits`], with every limit in `dimension` alone.
/// Spent tokens are the cluster buckets'.
async fn router_with_limits(
    mode: RateLimitMode,
    dimension: LimitDimension,
    scope: &str,
    spent: &[&str],
) -> TestResult<Option<(Option<ContainerAsync<Redis>>, axum::Router)>> {
    let Some((redis, url)) = pplx_space_db_test_fixtures::try_redis_url().await? else {
        return Ok(None);
    };
    let scope = format!("test_{scope}_{}:", std::process::id());
    let bucket = RequestRateBucket::from_url(&url)?;
    let one_token_limit = match dimension {
        LimitDimension::Caller => RouteLimit::per_caller(0.001),
        LimitDimension::Sandbox => RouteLimit {
            sandbox: Some(0.001),
            ..RouteLimit::default()
        },
        LimitDimension::Cluster => RouteLimit {
            cluster: Some(0.001),
            ..RouteLimit::default()
        },
    };
    let one_token = |route: &str| RateLimit {
        route: route.to_string(),
        limit: one_token_limit,
    };
    let routes = [STAT, START, ATTACH, SERVICE_PORT_ROUTE];
    // Sandbox and caller buckets are fresh per test, which names new
    // sandboxes and credentials; the shared ones are cleared.
    for route in routes {
        for shared in [Bucket::Cluster] {
            let key = RateLimitKey {
                key_prefix: &scope,
                bucket: shared,
                route,
            };
            bucket.clear(&key.to_string()).await?;
        }
    }
    let limits = || RateLimits {
        default: one_token_limit,
        routes: routes.into_iter().map(one_token).collect(),
    };
    let spender = RequestRateLimiter::with_bucket_and_key_prefix(
        RateLimitedService::DataPlane,
        RateLimitMode::Observe,
        limits(),
        bucket.clone(),
        &scope,
    );
    for route in spent {
        // Observe mode always admits; the take is what spends the token.
        assert_eq!(
            spender
                .check(&RateLimitRequest {
                    route,
                    caller: None,
                    sandbox_id: None,
                })
                .await,
            Ok(())
        );
    }
    let mut state = crate::tests::test_data_plane_state().await;
    state.ecw_hosts = std::sync::Arc::new(EcwHostConfig::from_env_value(Some(
        r#"[{"host":"example.test"}]"#,
    )));
    state.request_rate_limiter = RequestRateLimiter::with_bucket_and_key_prefix(
        RateLimitedService::DataPlane,
        mode,
        limits(),
        bucket,
        &scope,
    );
    Ok(Some((redis, router(state))))
}

fn request(method: Method, uri: &str, headers: HeaderMap) -> Request<Body> {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .body(Body::empty())
        .expect("request");
    *request.headers_mut() = headers;
    request
}

fn insecure_internal_rpc() -> bool {
    pplx_space_test_env::enter_test_process(&[(
        "SPACE_INTERNAL_RPC_INSECURE_DEV",
        Some(std::ffi::OsStr::new("true")),
    )])
}

/// An enforced, spent limit refuses before any handler, service-port
/// forwarding or auth runs, in the error shape of the client: ECW for an ECW
/// sandbox host, the Native envelope otherwise. Every 429 is counted with
/// `reason:request_rate`.
#[tokio::test]
async fn an_enforced_spent_limit_refuses_in_the_clients_error_shape() -> TestResult {
    if !insecure_internal_rpc() {
        return Ok(());
    }
    let Some((_redis, app)) = router_with_spent_limits(
        RateLimitMode::Enforce,
        "dp_enforced",
        &[STAT, START, ATTACH, SERVICE_PORT_ROUTE],
    )
    .await?
    else {
        return Ok(());
    };
    let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    for (method, uri, headers, ecw) in [
        (
            Method::POST,
            "/filesystem.Filesystem/Stat",
            host(ECW_ENVD_PORT),
            true,
        ),
        (
            Method::POST,
            "/process.Process/Start",
            host(ECW_ENVD_PORT),
            true,
        ),
        (Method::GET, "/some/app/page", host(8080), true),
        (
            Method::GET,
            "/v1/sessions/ses_1/attach",
            HeaderMap::new(),
            false,
        ),
    ] {
        let response = app
            .clone()
            .oneshot(request(method.clone(), uri, headers))
            .await?;
        assert_eq!(
            response.status(),
            StatusCode::TOO_MANY_REQUESTS,
            "{method} {uri}"
        );
        assert!(
            response.headers().contains_key(header::RETRY_AFTER),
            "{method} {uri}"
        );
        let body = response.into_body().collect().await?.to_bytes();
        let body = serde_json::from_slice::<serde_json::Value>(&body)?;
        if ecw {
            assert_eq!(body["code"], 429, "{uri}: {body}");
        } else {
            assert_eq!(body["error"]["code"], "rate_limited", "{uri}: {body}");
            assert_eq!(body["error"]["retryable"], true, "{uri}: {body}");
        }
    }
    let reasons = capture
        .finish()
        .into_iter()
        .filter(|metric| metric.name == "data_plane.http.too_many_requests")
        .filter(|metric| metric.tags.contains(&"reason:request_rate".to_string()))
        .count();
    assert_eq!(reasons, 4);
    // A request no route matched is never limited, even with every bucket
    // spent: it reaches the fallback.
    for _ in 0..3 {
        let response = app
            .clone()
            .oneshot(request(Method::GET, "/no/such/route", HeaderMap::new()))
            .await?;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
    Ok(())
}

/// A per-sandbox limit refuses a spent sandbox and admits another: one
/// sandbox's envd or app traffic never spends another's bucket.
#[tokio::test]
async fn a_sandbox_limit_holds_each_sandbox_to_its_own_bucket() -> TestResult {
    if !insecure_internal_rpc() {
        return Ok(());
    }
    let Some((_redis, app)) = router_with_limits(
        RateLimitMode::Enforce,
        LimitDimension::Sandbox,
        "dp_sandbox",
        &[],
    )
    .await?
    else {
        return Ok(());
    };
    let (spent, other) = (SandboxId::new(), SandboxId::new());
    for port in [ECW_ENVD_PORT, 8080] {
        let uri = if port == ECW_ENVD_PORT {
            "/process.Process/Start"
        } else {
            "/some/app/page"
        };
        let send = |sandbox_id| {
            app.clone()
                .oneshot(request(Method::POST, uri, sandbox_host(port, sandbox_id)))
        };
        assert_ne!(
            send(spent).await?.status(),
            StatusCode::TOO_MANY_REQUESTS,
            "{uri}"
        );
        assert_eq!(
            send(spent).await?.status(),
            StatusCode::TOO_MANY_REQUESTS,
            "{uri}"
        );
        assert_ne!(
            send(other).await?.status(),
            StatusCode::TOO_MANY_REQUESTS,
            "{uri}"
        );
    }
    Ok(())
}

/// A caller limit refuses a spent credential and admits another on the same
/// sandbox: one client's envd or app traffic never spends another's bucket.
#[tokio::test]
async fn a_caller_limit_holds_each_credential_to_its_own_bucket() -> TestResult {
    if !insecure_internal_rpc() {
        return Ok(());
    }
    let Some((_redis, app)) = router_with_limits(
        RateLimitMode::Enforce,
        LimitDimension::Caller,
        "dp_caller",
        &[],
    )
    .await?
    else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let (spent, other) = (
        format!("envd-{}", SandboxId::new()),
        format!("envd-{}", SandboxId::new()),
    );
    for (port, uri) in [
        (ECW_ENVD_PORT, "/process.Process/Start"),
        (8080, "/some/app/page"),
    ] {
        // The credential the port's auth checks, plus a fresh decoy in
        // another credential header each time, which must not mint a bucket.
        let credential_header = if port == ECW_ENVD_PORT {
            "x-access-token"
        } else {
            "e2b-traffic-access-token"
        };
        let send = |token: &str| {
            let mut headers = sandbox_host(port, sandbox_id);
            headers.insert(
                credential_header,
                HeaderValue::from_str(token).expect("token"),
            );
            headers.insert(
                "x-api-key",
                HeaderValue::from_str(&format!("decoy-{}", SandboxId::new())).expect("decoy"),
            );
            app.clone().oneshot(request(Method::POST, uri, headers))
        };
        assert_ne!(
            send(&spent).await?.status(),
            StatusCode::TOO_MANY_REQUESTS,
            "{uri}"
        );
        assert_eq!(
            send(&spent).await?.status(),
            StatusCode::TOO_MANY_REQUESTS,
            "{uri}"
        );
        assert_ne!(
            send(&other).await?.status(),
            StatusCode::TOO_MANY_REQUESTS,
            "{uri}"
        );
    }
    // A sandbox app's public visitors present no credential: they have no
    // caller bucket, so no one of them can spend the others'.
    for _ in 0..3 {
        let response = app
            .clone()
            .oneshot(request(
                Method::GET,
                "/",
                sandbox_host(8080, SandboxId::new()),
            ))
            .await?;
        assert_ne!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    }
    Ok(())
}

/// Probes are never limited, even with every bucket at one token.
#[tokio::test]
async fn probes_are_never_limited() -> TestResult {
    if !insecure_internal_rpc() {
        return Ok(());
    }
    let Some((_redis, app)) =
        router_with_spent_limits(RateLimitMode::Enforce, "dp_probes", &[]).await?
    else {
        return Ok(());
    };
    for _ in 0..3 {
        let response = app
            .clone()
            .oneshot(request(Method::GET, "/healthz", HeaderMap::new()))
            .await?;
        assert_eq!(response.status(), StatusCode::OK);
    }
    Ok(())
}

/// In observe mode a spent limit still admits: the request reaches routing.
#[tokio::test]
async fn an_observed_spent_limit_admits() -> TestResult {
    if !insecure_internal_rpc() {
        return Ok(());
    }
    let Some((_redis, app)) =
        router_with_spent_limits(RateLimitMode::Observe, "dp_observed", &[SERVICE_PORT_ROUTE])
            .await?
    else {
        return Ok(());
    };
    for _ in 0..3 {
        let response = app
            .clone()
            .oneshot(request(Method::GET, "/some/app/page", host(8080)))
            .await?;
        assert_ne!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    }
    Ok(())
}
