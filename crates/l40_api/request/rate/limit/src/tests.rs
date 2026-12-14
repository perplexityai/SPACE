use pplx_space_db_test_fixtures::try_redis_url;
use pplx_space_metrics_emit::test_capture::{CapturedCounter, capture_counters_guard};
use pplx_space_test_env::TestResult;
use testcontainers::ContainerAsync;
use testcontainers_modules::redis::Redis;

use super::*;

/// One token, then none for the rest of the test.
const SLOW: f64 = 0.001;
/// Never runs out during a test.
const AMPLE: f64 = 1_000_000.0;

/// A route no other test or test process uses, so tests can share one Redis.
fn unique_route(name: &str) -> String {
    format!("POST /test/{name}/{}/{{sandboxID}}", std::process::id())
}

fn limits(default: RouteLimit, route: &str, limit: RouteLimit) -> RateLimits {
    RateLimits {
        default,
        routes: HashMap::from([(route.to_string(), limit)]),
    }
}

/// A limiter over a test Redis, or `None` when none is available.
async fn limiter(
    mode: RateLimitMode,
    limits: RateLimits,
) -> TestResult<Option<(Option<ContainerAsync<Redis>>, RequestRateLimiter)>> {
    let Some((node, url)) = try_redis_url().await? else {
        return Ok(None);
    };
    let bucket = RequestRateBucket::from_url(&url)?;
    Ok(Some((node, RequestRateLimiter::new(mode, limits, bucket))))
}

fn decisions(captured: Vec<CapturedCounter>, route: &str) -> Vec<String> {
    let route_tag = format!("route:{route}");
    captured
        .into_iter()
        .filter(|metric| metric.name == "sandbox.api.rate_limit.decision")
        .filter(|metric| metric.tags.contains(&route_tag))
        .filter_map(|metric| {
            metric
                .tags
                .iter()
                .find_map(|tag| tag.strip_prefix("decision:").map(str::to_string))
        })
        .collect()
}

#[tokio::test]
async fn a_caller_limit_is_per_route_and_per_caller() -> TestResult {
    let route = unique_route("per_caller");
    let other = unique_route("per_caller_other");
    let Some((_redis, limiter)) = limiter(
        RateLimitMode::Enforce,
        limits(
            RouteLimit::per_caller(AMPLE),
            &route,
            RouteLimit::per_caller(SLOW),
        ),
    )
    .await?
    else {
        return Ok(());
    };
    assert_eq!(limiter.check(&route, Some("key-1")).await, Ok(()));
    let refused = limiter
        .check(&route, Some("key-1"))
        .await
        .expect_err("a spent limit refuses");
    // At 0.001/s the next token is about 1000 s away.
    assert!(
        (Duration::from_secs(1)..=Duration::from_secs(1000)).contains(&refused.retry_after),
        "{refused:?}"
    );
    // Another caller, and another route, have their own buckets.
    assert_eq!(limiter.check(&route, Some("key-2")).await, Ok(()));
    assert_eq!(limiter.check(&other, Some("key-1")).await, Ok(()));
    // A request without a credential has no caller bucket.
    for _ in 0..5 {
        assert_eq!(limiter.check(&route, None).await, Ok(()));
    }
    Ok(())
}

#[tokio::test]
async fn a_cluster_limit_caps_the_total_across_callers() -> TestResult {
    let route = unique_route("cluster");
    let Some((_redis, limiter)) = limiter(
        RateLimitMode::Enforce,
        limits(
            RouteLimit::per_caller(AMPLE),
            &route,
            RouteLimit {
                caller: Some(AMPLE),
                cluster: Some(SLOW),
            },
        ),
    )
    .await?
    else {
        return Ok(());
    };
    assert_eq!(limiter.check(&route, Some("key-1")).await, Ok(()));
    assert!(limiter.check(&route, Some("key-2")).await.is_err());
    assert!(limiter.check(&route, None).await.is_err());
    Ok(())
}

#[tokio::test]
async fn a_caller_refusal_does_not_charge_the_cluster() -> TestResult {
    let route = unique_route("stacked");
    let Some((_redis, limiter)) = limiter(
        RateLimitMode::Enforce,
        limits(
            RouteLimit::per_caller(AMPLE),
            &route,
            RouteLimit {
                caller: Some(SLOW),
                cluster: Some(AMPLE),
            },
        ),
    )
    .await?
    else {
        return Ok(());
    };
    let capture = capture_counters_guard();
    assert_eq!(limiter.check(&route, Some("key-1")).await, Ok(()));
    assert!(limiter.check(&route, Some("key-1")).await.is_err());
    assert_eq!(
        decisions(capture.finish(), &route),
        ["admitted", "admitted", "rejected"]
    );
    Ok(())
}

#[tokio::test]
async fn observe_mode_charges_but_admits() -> TestResult {
    let route = unique_route("observe");
    let Some((_redis, limiter)) = limiter(
        RateLimitMode::Observe,
        limits(
            RouteLimit::per_caller(SLOW),
            &route,
            RouteLimit::per_caller(SLOW),
        ),
    )
    .await?
    else {
        return Ok(());
    };
    let capture = capture_counters_guard();
    for _ in 0..3 {
        assert_eq!(limiter.check(&route, Some("key-1")).await, Ok(()));
    }
    assert_eq!(
        decisions(capture.finish(), &route),
        ["admitted", "rejected", "rejected"]
    );
    Ok(())
}

#[tokio::test]
async fn an_unreachable_store_admits() -> TestResult {
    // Nothing listens on port 1, so every take errors.
    let route = unique_route("unreachable");
    let limiter = RequestRateLimiter::new(
        RateLimitMode::Enforce,
        limits(
            RouteLimit::per_caller(SLOW),
            &route,
            RouteLimit::per_caller(SLOW),
        ),
        RequestRateBucket::from_url("redis://127.0.0.1:1")?,
    );
    let capture = capture_counters_guard();
    for _ in 0..3 {
        assert_eq!(limiter.check(&route, Some("key-1")).await, Ok(()));
    }
    assert_eq!(
        decisions(capture.finish(), &route),
        ["store_unavailable"; 3]
    );
    Ok(())
}

#[tokio::test]
async fn a_stalled_store_costs_at_most_the_take_timeout() -> TestResult {
    // A peer that accepts and never answers: every take runs to its timeout.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("redis://{}", listener.local_addr()?);
    let _peer = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            held.push(socket);
        }
    });
    let limiter = RequestRateLimiter::new(
        RateLimitMode::Enforce,
        RateLimits::default(),
        RequestRateBucket::from_url(&url)?.with_timeout(TAKE_TIMEOUT),
    );
    let started = std::time::Instant::now();
    assert_eq!(
        limiter.check("GET /v1/sandboxes", Some("key-1")).await,
        Ok(())
    );
    assert!(
        started.elapsed() < TAKE_TIMEOUT * 4,
        "{:?}",
        started.elapsed()
    );
    Ok(())
}

#[test]
fn bucket_keys_carry_no_hash_tag() {
    assert_eq!(
        bucket_key("cluster", "POST /v2/sandboxes/{sandboxID}/connect"),
        "space:rate_limit:cluster:POST /v2/sandboxes/<sandboxID>/connect"
    );
}
