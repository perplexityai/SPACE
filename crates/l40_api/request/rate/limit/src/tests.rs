use pplx_space_db_test_fixtures::try_redis_url;
use pplx_space_test_env::TestResult;
use testcontainers::ContainerAsync;
use testcontainers_modules::redis::Redis;

use super::*;

pub(crate) const CONNECT: &str = "POST /v2/sandboxes/{sandboxID}/connect";
pub(crate) const RESUME: &str = "POST /sandboxes/{sandboxID}/resume";
pub(crate) const CREATE: &str = "POST /v2/sandboxes";

/// A limit that grants one token and refills too slowly to grant another
/// during a test.
pub(crate) const SLOW: RouteLimit = RouteLimit::per_caller(0.001);

/// A limit that never runs out during a test.
const AMPLE: f64 = 1_000_000.0;

/// A bucket scope no other test process shares, so tests can share one Redis.
pub(crate) fn unique(name: &str) -> String {
    format!("test_{name}_{}", std::process::id())
}

pub(crate) fn per_caller(route: &str, limit: RouteLimit) -> RateLimit {
    RateLimit {
        route: route.to_string(),
        limit,
    }
}

pub(crate) fn sandbox(n: u128) -> SandboxId {
    SandboxId::from_uuid(uuid::Uuid::from_u128(n))
}

pub(crate) fn caller(n: u128) -> CallerKey {
    CallerKey::from_credential(&format!("test-credential-{n}")).expect("a non-empty credential")
}

pub(crate) fn limits(default: RouteLimit, routes: Vec<RateLimit>) -> RateLimits {
    RateLimits { default, routes }
}

/// A limiter over a test Redis in its own scope with the buckets of
/// `routes` emptied first, or `None` when no test Redis is available.
pub(crate) async fn limiter(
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

pub(crate) async fn limiter_over(
    service: RateLimitedService,
    node: Option<ContainerAsync<Redis>>,
    url: &str,
    mode: RateLimitMode,
    scope: &str,
    limits: RateLimits,
    routes: &[&str],
) -> TestResult<Option<(Option<ContainerAsync<Redis>>, RequestRateLimiter)>> {
    let bucket = RequestRateBucket::from_url(url)?;
    let key_prefix = format!("{scope}:");
    let mut buckets = vec![Bucket::Cluster];
    for n in 1..=3 {
        buckets.push(Bucket::Caller(caller(n)));
        buckets.push(Bucket::Sandbox(sandbox(n)));
    }
    for route in routes {
        for bucket_scope in &buckets {
            let key = RateLimitKey {
                key_prefix: &key_prefix,
                bucket: *bucket_scope,
                route,
            };
            bucket.clear(&key.to_string()).await?;
        }
    }
    Ok(Some((
        node,
        RequestRateLimiter::with_bucket_and_key_prefix(service, mode, limits, bucket, &key_prefix),
    )))
}

/// A request with no credential that names no sandbox.
pub(crate) fn anonymous(route: &str) -> RateLimitRequest<'_> {
    RateLimitRequest {
        route,
        caller: None,
        sandbox_id: None,
    }
}

pub(crate) fn from_caller(route: &str, n: u128) -> RateLimitRequest<'_> {
    RateLimitRequest {
        caller: Some(caller(n)),
        ..anonymous(route)
    }
}

/// A request from caller 1 that names no sandbox.
pub(crate) fn route(route: &str) -> RateLimitRequest<'_> {
    from_caller(route, 1)
}

pub(crate) fn in_sandbox(route: &str, caller_n: u128, sandbox_n: u128) -> RateLimitRequest<'_> {
    RateLimitRequest {
        sandbox_id: Some(sandbox(sandbox_n)),
        ..from_caller(route, caller_n)
    }
}

/// The `(dimension, decision)` of each decision `captured` holds for
/// `route`, in order.
fn decisions(
    captured: Vec<pplx_space_metrics_emit::test_capture::CapturedCounter>,
    route: &str,
) -> Vec<(String, String)> {
    let tag_value = |tags: &[String], name: &str| {
        tags.iter()
            .find_map(|tag| tag.strip_prefix(&format!("{name}:")).map(str::to_string))
            .unwrap_or_default()
    };
    captured
        .into_iter()
        .filter(|metric| metric.name.ends_with(".rate_limit.decision"))
        .filter(|metric| tag_value(&metric.tags, "route") == route)
        .map(|metric| {
            (
                tag_value(&metric.tags, "dimension"),
                tag_value(&metric.tags, "decision"),
            )
        })
        .collect()
}

fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
    expected
        .iter()
        .map(|(dimension, decision)| (dimension.to_string(), decision.to_string()))
        .collect()
}

#[test]
fn a_route_key_is_the_charged_method_and_the_route_template() {
    assert_eq!(
        route_key("POST", "/v2/sandboxes/{sandboxID}/connect"),
        CONNECT
    );
    assert_eq!(route_key("HEAD", "/v1/sandboxes"), "GET /v1/sandboxes");
    assert_eq!(route_key("BREW", "/v1/sandboxes"), "OTHER /v1/sandboxes");
    for method in LIMIT_METHODS {
        assert_eq!(limit_method(method), method);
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
async fn a_stalled_store_costs_at_most_the_take_timeout_and_admits() -> TestResult {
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
        limits(SLOW, vec![per_caller(CONNECT, SLOW)]),
        RequestRateBucket::from_url(&url)?.with_timeout(TAKE_TIMEOUT),
    );
    for _ in 0..3 {
        let started = std::time::Instant::now();
        assert_eq!(limiter.check(&route(CONNECT)).await, Ok(()));
        let elapsed = started.elapsed();
        assert!(
            elapsed >= TAKE_TIMEOUT && elapsed < TAKE_TIMEOUT * 4,
            "{elapsed:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_failing_store_opens_the_breaker_and_stops_costing_the_timeout() -> TestResult {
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
        limits(SLOW, vec![per_caller(CONNECT, SLOW)]),
        RequestRateBucket::from_url(&url)?.with_timeout(TAKE_TIMEOUT),
    );
    for _ in 0..BREAKER_FAILURES {
        let started = std::time::Instant::now();
        assert_eq!(limiter.check(&route(CONNECT)).await, Ok(()));
        assert!(started.elapsed() >= TAKE_TIMEOUT, "{:?}", started.elapsed());
    }
    // Open: admitted without waiting on the store.
    for _ in 0..10 {
        let started = std::time::Instant::now();
        assert_eq!(limiter.check(&route(CONNECT)).await, Ok(()));
        assert!(
            started.elapsed() < TAKE_TIMEOUT / 5,
            "{:?}",
            started.elapsed()
        );
    }
    // Closed again after BREAKER_OPEN: the next take probes the store.
    tokio::time::sleep(BREAKER_OPEN).await;
    let started = std::time::Instant::now();
    assert_eq!(limiter.check(&route(CONNECT)).await, Ok(()));
    assert!(started.elapsed() >= TAKE_TIMEOUT, "{:?}", started.elapsed());
    Ok(())
}

#[tokio::test]
async fn an_unreachable_redis_fails_open() -> TestResult {
    // Nothing listens on port 1, so every take errors.
    let bucket = RequestRateBucket::from_url("redis://127.0.0.1:1")?;
    let limiter = RequestRateLimiter::with_bucket(
        RateLimitedService::Api,
        RateLimitMode::Enforce,
        limits(SLOW, vec![per_caller(CONNECT, SLOW)]),
        bucket,
    );
    for _ in 0..3 {
        assert_eq!(limiter.check(&route(CONNECT)).await, Ok(()));
    }
    Ok(())
}

#[tokio::test]
async fn each_route_has_its_own_bucket() -> TestResult {
    let Some((_redis, limiter)) = limiter(
        RateLimitMode::Enforce,
        &unique("enforced"),
        limits(
            RouteLimit::per_caller(AMPLE),
            vec![per_caller(CONNECT, SLOW), per_caller(RESUME, SLOW)],
        ),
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
    // A route not listed has the default's own bucket.
    for _ in 0..5 {
        assert_eq!(limiter.check(&route(CREATE)).await, Ok(()));
    }
    Ok(())
}

#[tokio::test]
async fn observe_mode_charges_but_admits() -> TestResult {
    let create = "POST /v1/sandboxes";
    let Some((_redis, limiter)) = limiter(
        RateLimitMode::Observe,
        &unique("observed"),
        limits(
            RouteLimit::per_caller(AMPLE),
            vec![per_caller(create, SLOW)],
        ),
        &[create],
    )
    .await?
    else {
        return Ok(());
    };
    let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    for _ in 0..4 {
        assert_eq!(limiter.check(&from_caller(create, 1)).await, Ok(()));
    }
    let captured = capture.finish();
    for metric in captured
        .iter()
        .filter(|metric| metric.name == "sandbox.api.rate_limit.decision")
    {
        assert!(
            metric.tags.contains(&"mode:observe".to_string()),
            "{metric:?}"
        );
        // The caller is in neither the tags nor any other label.
        assert!(
            !metric
                .tags
                .iter()
                .any(|tag| tag.contains(&caller(1).to_string())),
            "{metric:?}"
        );
    }
    assert_eq!(
        decisions(captured, create),
        pairs(&[
            ("caller", "admitted"),
            ("caller", "rejected"),
            ("caller", "rejected"),
            ("caller", "rejected"),
        ])
    );
    Ok(())
}

#[tokio::test]
async fn an_unlisted_route_gets_the_default_in_its_own_bucket() -> TestResult {
    let Some((_redis, limiter)) = limiter(
        RateLimitMode::Enforce,
        &unique("default"),
        limits(
            SLOW,
            vec![per_caller(CONNECT, RouteLimit::per_caller(AMPLE))],
        ),
        &[CONNECT, CREATE, RESUME],
    )
    .await?
    else {
        return Ok(());
    };
    // Each unlisted route has one default token of its own.
    for unlisted in [CREATE, RESUME] {
        assert_eq!(limiter.check(&route(unlisted)).await, Ok(()), "{unlisted}");
        assert!(limiter.check(&route(unlisted)).await.is_err(), "{unlisted}");
    }
    // A listed route keeps its own limit.
    for _ in 0..5 {
        assert_eq!(limiter.check(&route(CONNECT)).await, Ok(()));
    }
    Ok(())
}

#[tokio::test]
async fn each_caller_has_its_own_bucket_and_anonymous_requests_skip_the_caller_limit() -> TestResult
{
    let Some((_redis, limiter)) = limiter(
        RateLimitMode::Enforce,
        &unique("per_caller"),
        limits(
            RouteLimit::per_caller(AMPLE),
            vec![per_caller(CONNECT, SLOW)],
        ),
        &[CONNECT],
    )
    .await?
    else {
        return Ok(());
    };
    // Caller 1 spending its token leaves caller 2's, whatever sandbox
    // either names.
    assert_eq!(limiter.check(&in_sandbox(CONNECT, 1, 1)).await, Ok(()));
    assert!(limiter.check(&in_sandbox(CONNECT, 1, 2)).await.is_err());
    assert_eq!(limiter.check(&in_sandbox(CONNECT, 2, 1)).await, Ok(()));
    assert!(limiter.check(&from_caller(CONNECT, 2)).await.is_err());
    // Requests without a credential have no caller bucket: sharing one
    // would let one of them shed the rest.
    let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    for _ in 0..5 {
        assert_eq!(limiter.check(&anonymous(CONNECT)).await, Ok(()));
    }
    assert_eq!(decisions(capture.finish(), CONNECT), pairs(&[]));
    Ok(())
}

#[tokio::test]
async fn a_sandbox_limit_gives_each_sandbox_its_own_bucket() -> TestResult {
    let Some((_redis, limiter)) = limiter(
        RateLimitMode::Enforce,
        &unique("per_sandbox"),
        limits(
            RouteLimit::per_caller(AMPLE),
            vec![per_caller(
                CONNECT,
                RouteLimit {
                    sandbox: Some(0.001),
                    ..RouteLimit::default()
                },
            )],
        ),
        &[CONNECT],
    )
    .await?
    else {
        return Ok(());
    };
    let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    // Sandbox 1 spending its token leaves sandbox 2's, whichever caller
    // asks.
    assert_eq!(limiter.check(&in_sandbox(CONNECT, 1, 1)).await, Ok(()));
    assert!(limiter.check(&in_sandbox(CONNECT, 2, 1)).await.is_err());
    assert_eq!(limiter.check(&in_sandbox(CONNECT, 1, 2)).await, Ok(()));
    assert!(limiter.check(&in_sandbox(CONNECT, 1, 2)).await.is_err());
    // A request naming no sandbox has nothing to charge there.
    for _ in 0..3 {
        assert_eq!(limiter.check(&from_caller(CONNECT, 1)).await, Ok(()));
    }
    assert_eq!(
        decisions(capture.finish(), CONNECT),
        pairs(&[
            ("sandbox", "admitted"),
            ("sandbox", "rejected"),
            ("sandbox", "admitted"),
            ("sandbox", "rejected"),
        ])
    );
    Ok(())
}

#[tokio::test]
async fn a_cluster_limit_caps_the_total_across_callers_and_sandboxes() -> TestResult {
    let Some((_redis, limiter)) = limiter(
        RateLimitMode::Enforce,
        &unique("cluster_scope"),
        limits(
            RouteLimit::per_caller(AMPLE),
            vec![per_caller(
                CONNECT,
                RouteLimit {
                    caller: Some(AMPLE),
                    sandbox: Some(AMPLE),
                    cluster: Some(0.001),
                },
            )],
        ),
        &[CONNECT],
    )
    .await?
    else {
        return Ok(());
    };
    // Every caller and sandbox, and none, shares the one token.
    assert_eq!(limiter.check(&in_sandbox(CONNECT, 1, 1)).await, Ok(()));
    assert!(limiter.check(&in_sandbox(CONNECT, 2, 2)).await.is_err());
    assert!(limiter.check(&anonymous(CONNECT)).await.is_err());
    Ok(())
}

#[tokio::test]
async fn a_refusal_stops_before_the_broader_buckets() -> TestResult {
    let Some((_redis, limiter)) = limiter(
        RateLimitMode::Enforce,
        &unique("stacked"),
        limits(
            RouteLimit::per_caller(AMPLE),
            vec![per_caller(
                CONNECT,
                RouteLimit {
                    caller: Some(0.001),
                    sandbox: Some(0.001),
                    cluster: Some(AMPLE),
                },
            )],
        ),
        &[CONNECT],
    )
    .await?
    else {
        return Ok(());
    };
    let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    // Passes all three.
    assert_eq!(limiter.check(&in_sandbox(CONNECT, 1, 1)).await, Ok(()));
    // Caller 1 is spent: neither its sandbox nor the cluster is charged.
    assert!(limiter.check(&in_sandbox(CONNECT, 1, 2)).await.is_err());
    // Sandbox 1 is spent: caller 2 is charged, the cluster is not.
    assert!(limiter.check(&in_sandbox(CONNECT, 2, 1)).await.is_err());
    assert_eq!(
        decisions(capture.finish(), CONNECT),
        pairs(&[
            ("caller", "admitted"),
            ("sandbox", "admitted"),
            ("cluster", "admitted"),
            ("caller", "rejected"),
            ("caller", "admitted"),
            ("sandbox", "rejected"),
        ])
    );
    Ok(())
}

#[tokio::test]
async fn services_share_a_routes_buckets_and_emit_their_own_metric() -> TestResult {
    let Some((node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let files = "POST /files";
    let scope = unique("services");
    let one_token = || limits(RouteLimit::per_caller(AMPLE), vec![per_caller(files, SLOW)]);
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
    // Bucket keys carry no service, so the same route key in two services
    // is one bucket.
    assert_eq!(api.check(&route(files)).await, Ok(()));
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
            "data_plane.rate_limit.decision",
        ]
    );
    Ok(())
}

#[test]
fn bucket_keys_are_namespaced_and_carry_no_hash_tag() {
    let key = |bucket, route| {
        RateLimitKey {
            key_prefix: "",
            bucket,
            route,
        }
        .to_string()
    };
    assert_eq!(
        key(Bucket::Cluster, CONNECT),
        "space:rate_limit:cluster:POST /v2/sandboxes/<sandboxID>/connect"
    );
    assert_eq!(
        key(Bucket::Sandbox(sandbox(1)), "POST /files"),
        "space:rate_limit:sandbox:00000000-0000-0000-0000-000000000001:POST /files"
    );
    let caller_key = key(Bucket::Caller(caller(1)), CONNECT);
    assert_eq!(
        caller_key,
        format!(
            "space:rate_limit:caller:{}:POST /v2/sandboxes/<sandboxID>/connect",
            caller(1)
        )
    );
    // Redis Cluster would hash only a `{...}` substring: no key may have one,
    // or every templated route's buckets share one slot.
    for route in [CONNECT, RESUME, "POST /v1/sandboxes/{sandbox_id}:wake"] {
        for bucket in [
            Bucket::Cluster,
            Bucket::Caller(caller(1)),
            Bucket::Sandbox(sandbox(1)),
        ] {
            let key = key(bucket, route);
            assert!(!key.contains('{') && !key.contains('}'), "{key}");
        }
    }
}

#[test]
fn a_caller_key_is_a_fixed_length_hash_that_never_shows_the_credential() {
    let credential = "e2b_0123456789abcdef";
    let key = CallerKey::from_credential(credential).expect("a non-empty credential");
    assert_eq!(CallerKey::from_credential(credential), Some(key));
    assert_ne!(
        CallerKey::from_credential("e2b_0123456789abcdeg"),
        Some(key)
    );
    assert_eq!(CallerKey::from_credential(""), None);
    let shown = key.to_string();
    assert_eq!(shown.len(), 32);
    assert!(shown.chars().all(|c| c.is_ascii_hexdigit()), "{shown}");
    assert!(!shown.contains(credential));
    // Not the plain SHA-256 auth stores, whose prefix a log could match.
    assert_eq!(format!("{key:?}"), "CallerKey(..)");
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

#[test]
fn a_bucket_holds_one_second_of_its_limit_and_at_least_one_token() {
    assert_eq!(burst(400.0), 400.0);
    assert_eq!(burst(0.5), 1.0);
}
