use pplx_space_db_test_fixtures::try_redis_url;
use pplx_space_test_env::TestResult;
use testcontainers::ContainerAsync;
use testcontainers_modules::redis::Redis;

use super::*;

const CONNECT: &str = "post_/v2/sandboxes/_sandboxid_/connect";
const RESUME: &str = "post_/sandboxes/_sandboxid_/resume";
const CREATE: &str = "post_/v2/sandboxes";

/// A bucket scope no other test process shares, so tests can share one Redis.
fn unique(name: &str) -> String {
    format!("test_{name}_{}", std::process::id())
}

/// A one-token limit that refills too slowly to grant another during a test.
fn slow_limit(route: &str) -> RateLimit {
    RateLimit {
        route: route.to_string(),
        rps: 0.001,
    }
}

fn limits(default_rps: f64, endpoints: Vec<RateLimit>) -> RateLimits {
    RateLimits {
        default_rps,
        endpoints,
    }
}

/// A limiter over a test Redis in its own scope with the buckets of
/// `routes` emptied first, or `None` when no test Redis is available.
async fn limiter(
    mode: RateLimitMode,
    scope: &str,
    limits: RateLimits,
    routes: &[&str],
) -> TestResult<Option<(Option<ContainerAsync<Redis>>, RequestRateLimiter)>> {
    let Some((node, url)) = try_redis_url().await? else {
        return Ok(None);
    };
    limiter_over(
        RateLimitedService::Api,
        node,
        &url,
        mode,
        scope,
        limits,
        routes,
    )
    .await
}

async fn limiter_over(
    service: RateLimitedService,
    node: Option<ContainerAsync<Redis>>,
    url: &str,
    mode: RateLimitMode,
    scope: &str,
    limits: RateLimits,
    routes: &[&str],
) -> TestResult<Option<(Option<ContainerAsync<Redis>>, RequestRateLimiter)>> {
    let bucket = RequestRateBucket::from_url(url)?;
    for route in routes {
        bucket.clear(&bucket_key(service, scope, route)).await?;
    }
    Ok(Some((
        node,
        RequestRateLimiter::with_bucket_in_scope(service, mode, limits, bucket, scope),
    )))
}

fn route(route: &str) -> RateLimitRequest<'_> {
    RateLimitRequest { route }
}

#[test]
fn limits_are_one_number_per_resource_name_and_a_default() {
    let parsed = parse_limits(
        r#"{"default": 50,
            "POST /v2/sandboxes/{sandboxID}/connect": 400,
            "post_/sandboxes/_sandboxid_/resume": 0.5}"#,
    )
    .expect("valid limits");
    assert_eq!(
        parsed,
        limits(
            50.0,
            vec![
                RateLimit {
                    route: RESUME.to_string(),
                    rps: 0.5,
                },
                RateLimit {
                    route: CONNECT.to_string(),
                    rps: 400.0,
                },
            ]
        )
    );
    // One second of the limit, and at least one token.
    assert_eq!(burst(400.0), 400.0);
    assert_eq!(burst(0.5), 1.0);
}

#[test]
fn an_unset_default_is_the_built_in_one() {
    for raw in ["", "  ", "{}"] {
        assert_eq!(parse_limits(raw), Ok(RateLimits::default()), "{raw:?}");
    }
    assert_eq!(
        parse_limits(r#"{"post_/v1/sandboxes": 5}"#).map(|limits| limits.default_rps),
        Ok(DEFAULT_RPS)
    );
}

#[test]
fn routes_normalize_like_datadog_resource_names() {
    for (raw, normalized) in [
        (
            "POST /v2/sandboxes/{sandboxID}/connect",
            "post_/v2/sandboxes/_sandboxid_/connect",
        ),
        (
            "post_/v2/sandboxes/_sandboxid_/connect",
            "post_/v2/sandboxes/_sandboxid_/connect",
        ),
        (
            "POST /v1/sandboxes/{sandbox_id}:wake",
            "post_/v1/sandboxes/_sandbox_id_:wake",
        ),
        ("  GET   /healthz ", "get_/healthz"),
    ] {
        assert_eq!(normalize_route(raw), normalized, "{raw}");
    }
}

#[test]
fn invalid_limits_are_refused() {
    for raw in [
        "not json",
        r#"{"post_/v1/sandboxes": 0}"#,
        r#"{"default": 0}"#,
        r#"{"default": -5}"#,
        r#"{"post_/v1/sandboxes": -1}"#,
        // Below MIN_RPS: the bucket's expiry would overflow the store's.
        r#"{"post_/v1/sandboxes": 0.0005}"#,
        r#"{"default": 1e-300}"#,
        r#"{"post_/v1/sandboxes": "10"}"#,
        r#"{"post_/v1/sandboxes": {"rps": 10}}"#,
        r#"{" ": 10}"#,
        // Two spellings of one endpoint.
        r#"{"POST /v1/sandboxes": 10, "post_/v1/sandboxes": 20}"#,
    ] {
        assert!(parse_limits(raw).is_err(), "{raw}");
    }
}

#[test]
fn the_smallest_limit_is_accepted() {
    let raw = format!(r#"{{"default": {MIN_RPS}}}"#);
    assert_eq!(
        parse_limits(&raw).map(|limits| limits.default_rps),
        Ok(MIN_RPS)
    );
}

#[test]
fn unset_the_api_observes_and_the_data_plane_is_off() {
    for (service, unset) in [
        (RateLimitedService::Api, RateLimitMode::Observe),
        (RateLimitedService::DataPlane, RateLimitMode::Off),
    ] {
        let parse = |value| RateLimitMode::parse(service.mode_env(), value, service.default_mode());
        assert_eq!(parse(None), unset, "{service:?}");
        assert_eq!(parse(Some("")), unset, "{service:?}");
        assert_eq!(parse(Some("bogus")), RateLimitMode::Observe, "{service:?}");
        assert_eq!(
            parse(Some("observe")),
            RateLimitMode::Observe,
            "{service:?}"
        );
        assert_eq!(
            parse(Some("enforce")),
            RateLimitMode::Enforce,
            "{service:?}"
        );
        assert_eq!(parse(Some(" off ")), RateLimitMode::Off, "{service:?}");
    }
}

#[test]
fn methods_are_charged_as_axum_dispatches_them() {
    for (method, charged) in [
        ("GET", "GET"),
        ("HEAD", "GET"),
        ("POST", "POST"),
        ("PUT", "PUT"),
        ("PATCH", "PATCH"),
        ("DELETE", "DELETE"),
        ("OPTIONS", "OPTIONS"),
        // Axum matches methods case-sensitively: these reach only the
        // method fallback, and share one bucket however many there are.
        ("get", "OTHER"),
        ("Post", "OTHER"),
        ("TRACE", "OTHER"),
        ("FOO", "OTHER"),
    ] {
        assert_eq!(limit_method(method), charged, "{method}");
    }
}

#[tokio::test]
async fn a_failing_store_opens_the_breaker_and_stops_costing_the_timeout() -> TestResult {
    // A peer that accepts and never answers: every take runs to its timeout.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("redis://{}", listener.local_addr()?);
    let _peer = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            held.push(socket);
        }
    });
    let limiter = RequestRateLimiter::with_bucket(
        RateLimitedService::Api,
        RateLimitMode::Enforce,
        limits(0.001, vec![slow_limit(CONNECT)]),
        RequestRateBucket::from_url(&url)?.with_timeout(TAKE_TIMEOUT),
    );
    for _ in 0..BREAKER_FAILURES {
        let started = Instant::now();
        assert_eq!(limiter.check(&route(CONNECT)).await, Ok(()));
        assert!(started.elapsed() >= TAKE_TIMEOUT, "{:?}", started.elapsed());
    }
    // Open: admitted without waiting on the store.
    for _ in 0..10 {
        let started = Instant::now();
        assert_eq!(limiter.check(&route(CONNECT)).await, Ok(()));
        assert!(
            started.elapsed() < TAKE_TIMEOUT / 5,
            "{:?}",
            started.elapsed()
        );
    }
    Ok(())
}

#[tokio::test]
async fn off_or_no_redis_admit_everything() {
    for config in [
        RequestRateLimitConfig {
            service: RateLimitedService::Api,
            mode: RateLimitMode::Enforce,
            limits: limits(0.001, vec![slow_limit(CONNECT)]),
            redis_url: None,
        },
        RequestRateLimitConfig {
            service: RateLimitedService::DataPlane,
            mode: RateLimitMode::Off,
            limits: limits(0.001, vec![slow_limit(CONNECT)]),
            redis_url: Some("redis://127.0.0.1:1".to_string()),
        },
    ] {
        let limiter = RequestRateLimiter::with_config(config);
        assert!(!limiter.is_enabled());
        for _ in 0..3 {
            assert_eq!(limiter.check(&route(CONNECT)).await, Ok(()));
        }
    }
}

#[tokio::test]
async fn an_unreachable_redis_fails_open() -> TestResult {
    // Nothing listens on port 1, so every take errors.
    let bucket = RequestRateBucket::from_url("redis://127.0.0.1:1")?;
    let limiter = RequestRateLimiter::with_bucket(
        RateLimitedService::Api,
        RateLimitMode::Enforce,
        limits(0.001, vec![slow_limit(CONNECT)]),
        bucket,
    );
    for _ in 0..3 {
        assert_eq!(limiter.check(&route(CONNECT)).await, Ok(()));
    }
    Ok(())
}

#[tokio::test]
async fn each_endpoint_has_its_own_bucket() -> TestResult {
    let Some((_redis, limiter)) = limiter(
        RateLimitMode::Enforce,
        &unique("enforced"),
        limits(1000.0, vec![slow_limit(CONNECT), slow_limit(RESUME)]),
        &[CONNECT, RESUME, CREATE],
    )
    .await?
    else {
        return Ok(());
    };

    // Spending connect's token leaves resume's.
    assert_eq!(limiter.check(&route(CONNECT)).await, Ok(()));
    let refused = limiter
        .check(&route(CONNECT))
        .await
        .expect_err("a spent limit refuses");
    assert!(refused.retry_after >= RETRY_AFTER_FLOOR, "{refused:?}");
    // At 0.001/s the next token is about 1000 s away.
    assert!(
        refused.retry_after <= Duration::from_secs(1000) + RETRY_AFTER_JITTER,
        "{refused:?}"
    );
    assert_eq!(limiter.check(&route(RESUME)).await, Ok(()));
    assert!(limiter.check(&route(RESUME)).await.is_err());
    // An endpoint not listed has the default's own bucket.
    for _ in 0..5 {
        assert_eq!(limiter.check(&route(CREATE)).await, Ok(()));
    }
    Ok(())
}

#[tokio::test]
async fn observe_mode_charges_but_admits() -> TestResult {
    let Some((_redis, limiter)) = limiter(
        RateLimitMode::Observe,
        &unique("observed"),
        limits(1000.0, vec![slow_limit("post_/v1/sandboxes")]),
        &["post_/v1/sandboxes"],
    )
    .await?
    else {
        return Ok(());
    };
    let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    for _ in 0..4 {
        assert_eq!(limiter.check(&route("post_/v1/sandboxes")).await, Ok(()));
    }
    let captured = capture.finish();
    let decisions = captured
        .iter()
        .filter(|metric| metric.name == "sandbox.api.rate_limit.decision")
        .filter(|metric| {
            metric
                .tags
                .contains(&"resource_name:post_/v1/sandboxes".to_string())
        })
        .map(|metric| {
            assert!(
                metric.tags.contains(&"mode:observe".to_string()),
                "{metric:?}"
            );
            metric
                .tags
                .iter()
                .find_map(|tag| tag.strip_prefix("decision:"))
                .unwrap_or_default()
                .to_string()
        })
        .collect::<Vec<_>>();
    assert_eq!(decisions, ["admitted", "rejected", "rejected", "rejected"]);
    Ok(())
}

#[tokio::test]
async fn an_unlisted_endpoint_gets_the_default_in_its_own_bucket() -> TestResult {
    let unmatched = "unmatched";
    let Some((_redis, limiter)) = limiter(
        RateLimitMode::Enforce,
        &unique("default"),
        limits(
            0.001,
            vec![RateLimit {
                route: CONNECT.to_string(),
                rps: 1000.0,
            }],
        ),
        &[CONNECT, CREATE, unmatched],
    )
    .await?
    else {
        return Ok(());
    };
    // Each unlisted endpoint has one default token of its own.
    for unlisted in [CREATE, unmatched] {
        assert_eq!(limiter.check(&route(unlisted)).await, Ok(()), "{unlisted}");
        assert!(limiter.check(&route(unlisted)).await.is_err(), "{unlisted}");
    }
    // A listed endpoint keeps its own limit.
    for _ in 0..5 {
        assert_eq!(limiter.check(&route(CONNECT)).await, Ok(()));
    }
    Ok(())
}

#[tokio::test]
async fn each_service_has_its_own_buckets_and_metric() -> TestResult {
    let Some((node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let files = "post_/files";
    let scope = unique("services");
    let one_token = || limits(1000.0, vec![slow_limit(files)]);
    let Some((_node, api)) = limiter_over(
        RateLimitedService::Api,
        node,
        &url,
        RateLimitMode::Enforce,
        &scope,
        one_token(),
        &[files],
    )
    .await?
    else {
        return Ok(());
    };
    let Some((_, data_plane)) = limiter_over(
        RateLimitedService::DataPlane,
        None,
        &url,
        RateLimitMode::Enforce,
        &scope,
        one_token(),
        &[files],
    )
    .await?
    else {
        return Ok(());
    };
    let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    // The same resource name in two services is two buckets.
    assert_eq!(api.check(&route(files)).await, Ok(()));
    assert!(api.check(&route(files)).await.is_err());
    assert_eq!(data_plane.check(&route(files)).await, Ok(()));
    assert!(data_plane.check(&route(files)).await.is_err());
    let names = capture
        .finish()
        .into_iter()
        .filter(|metric| metric.name.ends_with(".rate_limit.decision"))
        .map(|metric| metric.name)
        .collect::<Vec<_>>();
    assert_eq!(
        names,
        [
            "sandbox.api.rate_limit.decision",
            "sandbox.api.rate_limit.decision",
            "data_plane.rate_limit.decision",
            "data_plane.rate_limit.decision",
        ]
    );
    Ok(())
}

#[test]
fn bucket_keys_are_namespaced_by_service() {
    assert_eq!(
        bucket_key(RateLimitedService::Api, "cluster", CONNECT),
        "space:api:rate_limit:cluster:post_/v2/sandboxes/_sandboxid_/connect"
    );
    assert_eq!(
        bucket_key(RateLimitedService::DataPlane, "cluster", "post_/files"),
        "space:data_plane:rate_limit:cluster:post_/files"
    );
}

#[test]
fn retry_after_waits_for_the_missing_token_plus_jitter() {
    for (remaining, rps, earliest) in [
        // At or above one token a second the header floor binds.
        (0.0, 400.0, RETRY_AFTER_FLOOR),
        (0.9, 1.0, RETRY_AFTER_FLOOR),
        // Below it the wait is real, rounded up.
        (0.0, 0.1, Duration::from_secs(10)),
        (0.75, 0.1, Duration::from_secs(3)),
        // A rate too small for an honest hint lands on the cap.
        (0.0, 1e-320, RETRY_AFTER_CAP),
    ] {
        for _ in 0..50 {
            let hint = retry_after(remaining, rps);
            assert!(
                hint >= earliest && hint <= earliest + RETRY_AFTER_JITTER,
                "{remaining} {rps}: {hint:?}"
            );
        }
    }
}
