use pplx_space_db_test_fixtures::try_redis_url;
use pplx_space_test_env::TestResult;
use testcontainers::ContainerAsync;
use testcontainers_modules::redis::Redis;

use super::*;

pub(crate) const CONNECT: &str = "post_/v2/sandboxes/_sandboxid_/connect";
pub(crate) const RESUME: &str = "post_/sandboxes/_sandboxid_/resume";
pub(crate) const CREATE: &str = "post_/v2/sandboxes";

/// A bucket scope no other test process shares, so tests can share one Redis.
pub(crate) fn unique(name: &str) -> String {
    format!("test_{name}_{}", std::process::id())
}

/// A one-token limit that refills too slowly to grant another during a test.
pub(crate) fn slow_limit(route: &str) -> RateLimit {
    RateLimit {
        route: route.to_string(),
        rps: 0.001,
        scope: LimitScope::Sandbox,
    }
}

/// [`slow_limit`] over the endpoint's cluster-wide bucket.
pub(crate) fn slow_cluster_limit(route: &str) -> RateLimit {
    RateLimit {
        scope: LimitScope::Cluster,
        ..slow_limit(route)
    }
}

pub(crate) fn sandbox(n: u128) -> SandboxId {
    SandboxId::from_uuid(uuid::Uuid::from_u128(n))
}

pub(crate) fn limits(default_rps: f64, endpoints: Vec<RateLimit>) -> RateLimits {
    RateLimits {
        default_rps,
        endpoints,
    }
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
    for route in routes {
        bucket
            .clear(&bucket_key(
                service,
                &key_prefix,
                BucketScope::Cluster,
                route,
            ))
            .await?;
        for n in 1..=2 {
            bucket
                .clear(&bucket_key(
                    service,
                    &key_prefix,
                    BucketScope::Sandbox(sandbox(n)),
                    route,
                ))
                .await?;
        }
    }
    Ok(Some((
        node,
        RequestRateLimiter::with_bucket_and_key_prefix(service, mode, limits, bucket, &key_prefix),
    )))
}

pub(crate) fn route(route: &str) -> RateLimitRequest<'_> {
    RateLimitRequest {
        route,
        sandbox_id: None,
    }
}

pub(crate) fn in_sandbox(route: &str, n: u128) -> RateLimitRequest<'_> {
    RateLimitRequest {
        route,
        sandbox_id: Some(sandbox(n)),
    }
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
        limits(0.001, vec![slow_limit(CONNECT)]),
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
                scope: LimitScope::Sandbox,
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
async fn a_per_sandbox_limit_gives_each_sandbox_its_own_bucket() -> TestResult {
    let Some((_redis, limiter)) = limiter(
        RateLimitMode::Enforce,
        &unique("per_sandbox"),
        limits(1000.0, vec![slow_limit(CONNECT)]),
        &[CONNECT],
    )
    .await?
    else {
        return Ok(());
    };
    let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    // Sandbox 1 spending its token leaves sandbox 2's.
    assert_eq!(limiter.check(&in_sandbox(CONNECT, 1)).await, Ok(()));
    assert!(limiter.check(&in_sandbox(CONNECT, 1)).await.is_err());
    assert_eq!(limiter.check(&in_sandbox(CONNECT, 2)).await, Ok(()));
    assert!(limiter.check(&in_sandbox(CONNECT, 2)).await.is_err());
    // A request naming no sandbox charges the endpoint's cluster bucket.
    assert_eq!(limiter.check(&route(CONNECT)).await, Ok(()));
    assert!(limiter.check(&route(CONNECT)).await.is_err());
    let scopes = capture
        .finish()
        .into_iter()
        .filter(|metric| metric.name == "sandbox.api.rate_limit.decision")
        .filter_map(|metric| {
            metric
                .tags
                .iter()
                .find_map(|tag| tag.strip_prefix("scope:").map(str::to_string))
        })
        .collect::<Vec<_>>();
    assert_eq!(
        scopes,
        [
            "sandbox", "sandbox", "sandbox", "sandbox", "cluster", "cluster"
        ]
    );
    Ok(())
}

#[tokio::test]
async fn a_cluster_limit_caps_the_total_across_sandboxes() -> TestResult {
    let Some((_redis, limiter)) = limiter(
        RateLimitMode::Enforce,
        &unique("cluster_scope"),
        limits(1000.0, vec![slow_cluster_limit(CONNECT)]),
        &[CONNECT],
    )
    .await?
    else {
        return Ok(());
    };
    // Every sandbox, and no sandbox, shares the one token.
    assert_eq!(limiter.check(&in_sandbox(CONNECT, 1)).await, Ok(()));
    assert!(limiter.check(&in_sandbox(CONNECT, 2)).await.is_err());
    assert!(limiter.check(&route(CONNECT)).await.is_err());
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
        bucket_key(RateLimitedService::Api, "", BucketScope::Cluster, CONNECT),
        "space:api:rate_limit:cluster:post_/v2/sandboxes/_sandboxid_/connect"
    );
    assert_eq!(
        bucket_key(
            RateLimitedService::DataPlane,
            "",
            BucketScope::Cluster,
            "post_/files"
        ),
        "space:data_plane:rate_limit:cluster:post_/files"
    );
    assert_eq!(
        bucket_key(
            RateLimitedService::DataPlane,
            "",
            BucketScope::Sandbox(sandbox(1)),
            "post_/files"
        ),
        "space:data_plane:rate_limit:sandbox:00000000-0000-0000-0000-000000000001:post_/files"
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

#[test]
fn a_bucket_holds_one_second_of_its_limit_and_at_least_one_token() {
    assert_eq!(burst(400.0), 400.0);
    assert_eq!(burst(0.5), 1.0);
}
