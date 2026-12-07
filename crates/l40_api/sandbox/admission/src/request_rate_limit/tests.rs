use pplx_space_db_test_fixtures::try_redis_url;
use pplx_space_sandbox_admission_store::request_rate_key;
use pplx_space_substrate::retry_after::{RETRY_AFTER_FLOOR, RETRY_AFTER_JITTER};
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

/// A limiter over a test Redis in its own scope with every bucket emptied
/// first, or `None` when no test Redis is available.
async fn limiter(
    mode: RateLimitMode,
    scope: &str,
    limits: Vec<RateLimit>,
) -> TestResult<Option<(Option<ContainerAsync<Redis>>, RequestRateLimiter)>> {
    let Some((node, url)) = try_redis_url().await? else {
        return Ok(None);
    };
    let bucket = RequestRateBucket::from_url(&url)?;
    for limit in &limits {
        bucket.clear(&request_rate_key(scope, &limit.route)).await?;
    }
    Ok(Some((
        node,
        RequestRateLimiter::with_bucket_in_scope(mode, limits, bucket, scope),
    )))
}

fn route(route: &str) -> RateLimitRequest<'_> {
    RateLimitRequest { route }
}

#[test]
fn limits_are_one_number_per_resource_name() {
    let limits = parse_limits(
        r#"{"POST /v2/sandboxes/{sandboxID}/connect": 400,
            "post_/sandboxes/_sandboxid_/resume": 0.5}"#,
    )
    .expect("valid limits");
    assert_eq!(
        limits,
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
    );
    // One second of the limit, and at least one token.
    assert_eq!(limits[1].burst(), 400.0);
    assert_eq!(limits[0].burst(), 1.0);
    assert_eq!(parse_limits("  "), Ok(Vec::new()));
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
        r#"{"post_/v1/sandboxes": -1}"#,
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
fn the_mode_defaults_to_observe() {
    assert_eq!(RateLimitMode::parse(None), RateLimitMode::Observe);
    assert_eq!(RateLimitMode::parse(Some("")), RateLimitMode::Observe);
    assert_eq!(RateLimitMode::parse(Some("bogus")), RateLimitMode::Observe);
    assert_eq!(
        RateLimitMode::parse(Some("enforce")),
        RateLimitMode::Enforce
    );
    assert_eq!(RateLimitMode::parse(Some(" off ")), RateLimitMode::Off);
}

#[tokio::test]
async fn no_limits_or_no_redis_admit_everything() {
    for config in [
        RequestRateLimitConfig {
            mode: RateLimitMode::Enforce,
            limits: Vec::new(),
            redis_url: Some("redis://127.0.0.1:1".to_string()),
        },
        RequestRateLimitConfig {
            mode: RateLimitMode::Enforce,
            limits: vec![slow_limit(CONNECT)],
            redis_url: None,
        },
        RequestRateLimitConfig {
            mode: RateLimitMode::Off,
            limits: vec![slow_limit(CONNECT)],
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
    let limiter =
        RequestRateLimiter::with_bucket(RateLimitMode::Enforce, vec![slow_limit(CONNECT)], bucket);
    for _ in 0..3 {
        assert_eq!(limiter.check(&route(CONNECT)).await, Ok(()));
    }
    Ok(())
}

#[tokio::test]
async fn each_endpoint_has_its_own_bucket_and_unlisted_ones_are_unlimited() -> TestResult {
    let Some((_redis, limiter)) = limiter(
        RateLimitMode::Enforce,
        &unique("enforced"),
        vec![slow_limit(CONNECT), slow_limit(RESUME)],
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
    // An endpoint not listed is never limited.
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
        vec![slow_limit("post_/v1/sandboxes")],
    )
    .await?
    else {
        return Ok(());
    };
    let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    for _ in 0..4 {
        assert_eq!(limiter.check(&route("post_/v1/sandboxes")).await, Ok(()));
    }
    // An unlisted endpoint emits nothing.
    assert_eq!(limiter.check(&route(CREATE)).await, Ok(()));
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
