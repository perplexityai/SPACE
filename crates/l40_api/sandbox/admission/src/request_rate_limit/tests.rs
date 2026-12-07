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
const GET: &str = "get_/sandboxes/_sandboxid_";

/// A limit name no other test process shares, so tests can share one Redis.
fn unique(name: &str) -> String {
    format!("{name}_{}", std::process::id())
}

/// A limit with `burst` tokens that refills too slowly to grant another
/// during a test.
fn slow_limit(name: &str, burst: f64, routes: &[&str]) -> RateLimit {
    RateLimit {
        name: name.to_string(),
        rps: 0.001,
        burst,
        routes: routes.iter().map(|route| route.to_string()).collect(),
        scope: RateLimitScope::Cluster,
    }
}

/// A limiter over a test Redis with every listed bucket emptied first, or
/// `None` when no test Redis is available.
async fn limiter(
    mode: RateLimitMode,
    limits: Vec<RateLimit>,
) -> TestResult<Option<(Option<ContainerAsync<Redis>>, RequestRateLimiter)>> {
    let Some((node, url)) = try_redis_url().await? else {
        return Ok(None);
    };
    let bucket = RequestRateBucket::from_url(&url)?;
    for limit in &limits {
        bucket
            .clear(&request_rate_key(limit.scope.as_str(), &limit.name))
            .await?;
    }
    Ok(Some((
        node,
        RequestRateLimiter::with_bucket(mode, limits, bucket),
    )))
}

fn route(route: &str) -> RateLimitRequest<'_> {
    RateLimitRequest { route }
}

#[test]
fn limits_parse_with_a_default_burst_and_scope() {
    let limits = parse_limits(
        r#"{"restore":{"rps":400,"routes":["POST /v2/sandboxes/{sandboxID}/connect","post_/sandboxes/_sandboxid_/resume"]},
            "all":{"rps":10,"burst":15,"routes":["*"],"scope":"cluster"}}"#,
    )
    .expect("valid limits");
    assert_eq!(
        limits,
        vec![
            RateLimit {
                name: "all".to_string(),
                rps: 10.0,
                burst: 15.0,
                routes: vec!["*".to_string()],
                scope: RateLimitScope::Cluster,
            },
            RateLimit {
                name: "restore".to_string(),
                rps: 400.0,
                burst: 800.0,
                routes: vec![
                    "post_/v2/sandboxes/_sandboxid_/connect".to_string(),
                    "post_/sandboxes/_sandboxid_/resume".to_string(),
                ],
                scope: RateLimitScope::Cluster,
            },
        ]
    );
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
        r#"{"x":{"rps":0,"routes":["*"]}}"#,
        r#"{"x":{"rps":-1,"routes":["*"]}}"#,
        r#"{"x":{"rps":1,"burst":0.5,"routes":["*"]}}"#,
        r#"{"x":{"rps":1,"routes":[]}}"#,
        r#"{"x":{"rps":1,"routes":[""]}}"#,
        r#"{"Bad-Name":{"rps":1,"routes":["*"]}}"#,
        r#"{"x":{"rps":1,"routes":["*"],"scope":"tenant"}}"#,
        r#"{"x":{"rps":1,"routes":["*"],"typo":true}}"#,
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
            limits: vec![slow_limit("x", 1.0, &["*"])],
            redis_url: None,
        },
        RequestRateLimitConfig {
            mode: RateLimitMode::Off,
            limits: vec![slow_limit("x", 1.0, &["*"])],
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
        RateLimitMode::Enforce,
        vec![slow_limit("x", 1.0, &["*"])],
        bucket,
    );
    for _ in 0..3 {
        assert_eq!(limiter.check(&route(CONNECT)).await, Ok(()));
    }
    Ok(())
}

#[tokio::test]
async fn an_enforced_spent_limit_refuses_only_its_routes() -> TestResult {
    let name = unique("enforced");
    let Some((_redis, limiter)) = limiter(
        RateLimitMode::Enforce,
        vec![slow_limit(&name, 2.0, &[CONNECT, RESUME])],
    )
    .await?
    else {
        return Ok(());
    };

    // Connect and resume share the bucket.
    assert_eq!(limiter.check(&route(CONNECT)).await, Ok(()));
    assert_eq!(limiter.check(&route(RESUME)).await, Ok(()));
    for spent in [CONNECT, RESUME] {
        let refused = limiter
            .check(&route(spent))
            .await
            .expect_err("a spent limit refuses");
        assert_eq!(refused.limit, name);
        assert!(refused.retry_after >= RETRY_AFTER_FLOOR, "{refused:?}");
        // At 0.001/s the next token is about 1000 s away.
        assert!(
            refused.retry_after <= Duration::from_secs(1000) + RETRY_AFTER_JITTER,
            "{refused:?}"
        );
    }
    // A route the limit doesn't list never charges it.
    for _ in 0..5 {
        assert_eq!(limiter.check(&route(CREATE)).await, Ok(()));
    }
    Ok(())
}

#[tokio::test]
async fn observe_mode_charges_but_admits() -> TestResult {
    let name = unique("observed");
    let Some((_redis, limiter)) =
        limiter(RateLimitMode::Observe, vec![slow_limit(&name, 1.0, &["*"])]).await?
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
        .filter(|metric| metric.tags.contains(&format!("limit:{name}")))
        .map(|metric| {
            assert!(
                metric.tags.contains(&"mode:observe".to_string()),
                "{metric:?}"
            );
            assert!(
                metric
                    .tags
                    .contains(&"resource_name:post_/v1/sandboxes".to_string()),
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
async fn a_request_charges_every_limit_that_lists_it() -> TestResult {
    let all = unique("all_routes");
    let connect = unique("connect_only");
    let Some((_redis, limiter)) = limiter(
        RateLimitMode::Enforce,
        vec![
            slow_limit(&all, 2.0, &["*"]),
            slow_limit(&connect, 1.0, &[CONNECT]),
        ],
    )
    .await?
    else {
        return Ok(());
    };

    // Takes one from each.
    assert_eq!(limiter.check(&route(CONNECT)).await, Ok(()));
    // The connect limit is spent; the total still has tokens for other routes.
    let refused = limiter
        .check(&route(CONNECT))
        .await
        .expect_err("the connect limit is spent");
    assert_eq!(refused.limit, connect);
    // That refused connect still charged the total, which is now spent.
    let refused = limiter
        .check(&route(GET))
        .await
        .expect_err("the total is spent");
    assert_eq!(refused.limit, all);
    Ok(())
}
