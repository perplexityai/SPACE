use pplx_space_test_env::TestResult;

use super::*;
use crate::DEFAULT_RPS;
use crate::tests::{CONNECT, CREATE, RESUME, SLOW, limits, per_caller, route};

const API: RateLimitedService = RateLimitedService::Api;
const DATA_PLANE: RateLimitedService = RateLimitedService::DataPlane;

#[test]
fn limits_are_per_route_key_with_a_default() {
    let parsed = parse_limits(
        API,
        r#"{"default": 50,
            "POST /v2/sandboxes/{sandboxID}/connect": {"caller": 40, "sandbox": 10, "cluster": 400},
            "POST /sandboxes/{sandboxID}/resume": 0.5,
            "POST /v2/sandboxes": {"cluster": 7}}"#,
    )
    .expect("valid limits");
    assert_eq!(
        parsed,
        limits(
            RouteLimit::per_caller(50.0),
            vec![
                per_caller(RESUME, RouteLimit::per_caller(0.5)),
                per_caller(
                    CREATE,
                    RouteLimit {
                        cluster: Some(7.0),
                        ..RouteLimit::default()
                    }
                ),
                per_caller(
                    CONNECT,
                    RouteLimit {
                        caller: Some(40.0),
                        sandbox: Some(10.0),
                        cluster: Some(400.0),
                    }
                ),
            ]
        )
    );
}

#[test]
fn the_default_can_stack_dimensions_too() {
    assert_eq!(
        parse_limits(API, r#"{"default": {"caller": 20, "cluster": 2000}}"#)
            .map(|limits| limits.default),
        Ok(RouteLimit {
            caller: Some(20.0),
            sandbox: None,
            cluster: Some(2000.0),
        })
    );
}

#[test]
fn an_unset_default_is_the_built_in_one() {
    for raw in ["", "  ", "{}"] {
        assert_eq!(parse_limits(API, raw), Ok(RateLimits::default()), "{raw:?}");
    }
    assert_eq!(
        parse_limits(API, r#"{"POST /v1/sandboxes": 5}"#).map(|limits| limits.default),
        Ok(RouteLimit::per_caller(DEFAULT_RPS))
    );
}

#[test]
fn invalid_limits_are_refused() {
    for raw in [
        "not json",
        r#"{"POST /v1/sandboxes": 0}"#,
        r#"{"default": 0}"#,
        r#"{"default": -5}"#,
        r#"{"POST /v1/sandboxes": -1}"#,
        // Below MIN_RPS: the bucket's expiry would overflow the store's.
        r#"{"POST /v1/sandboxes": 0.0005}"#,
        r#"{"default": 1e-300}"#,
        r#"{"POST /v1/sandboxes": "10"}"#,
        r#"{"POST /v1/sandboxes": {}}"#,
        r#"{"default": {}}"#,
        r#"{"POST /v1/sandboxes": {"cluster": 0}}"#,
        r#"{"POST /v1/sandboxes": {"tenant": 10}}"#,
        r#"{"POST /v1/sandboxes": {"rps": 10, "scope": "cluster"}}"#,
        r#"{"POST /v1/sandboxes": {"caller": "10"}}"#,
        r#"{"POST /v1/sandboxes": [10]}"#,
        // Listed twice: refused rather than the last one winning.
        r#"{"POST /v1/sandboxes": 10, "POST /v1/sandboxes": 20}"#,
        r#"{"default": 10, "default": 20}"#,
    ] {
        assert!(parse_limits(API, raw).is_err(), "{raw}");
    }
}

#[test]
fn a_route_key_the_service_never_charges_is_refused() {
    for listed in [
        // Datadog's spelling of a resource name.
        "post_/v2/sandboxes/_sandboxid_/connect",
        // Axum matches methods case-sensitively; HEAD is charged to GET.
        "post /v1/sandboxes",
        "HEAD /v1/sandboxes",
        "BREW /v1/sandboxes",
        "POST v1/sandboxes",
        "POST  /v1/sandboxes",
        "POST /v1/sandboxes ",
        // Datadog's `?` placeholder, a query, a trailing slash.
        "POST /v2/sandboxes/?/connect",
        "GET /v1/sandboxes?state=running",
        "GET /v1/sandboxes/",
        "/v1/sandboxes",
        " ",
        "",
        // No route matched: such a request is never limited.
        "unmatched",
        // The data plane's alone.
        SERVICE_PORT_ROUTE,
    ] {
        let raw = serde_json::json!({ listed: 10 }).to_string();
        let error = parse_limits(API, &raw).expect_err(listed);
        assert!(error.contains("http.route"), "{listed}: {error}");
    }
    for listed in [SERVICE_PORT_ROUTE, "OTHER /files", "GET /health", "GET /"] {
        let raw = serde_json::json!({ listed: 10 }).to_string();
        assert!(parse_limits(DATA_PLANE, &raw).is_ok(), "{listed}");
    }
}

#[test]
fn the_smallest_limit_is_accepted() {
    let raw = format!(r#"{{"default": {MIN_RPS}}}"#);
    assert_eq!(
        parse_limits(API, &raw).map(|limits| limits.default),
        Ok(RouteLimit::per_caller(MIN_RPS))
    );
}

#[test]
fn unset_every_service_is_off() {
    for (service, unset) in [
        (RateLimitedService::Api, RateLimitMode::Off),
        (RateLimitedService::DataPlane, RateLimitMode::Off),
    ] {
        let parse =
            |value| RateLimitMode::parse(service.mode_env(), value, service.default_mode()).ok();
        assert_eq!(parse(None), Some(unset), "{service:?}");
        assert_eq!(parse(Some("")), Some(unset), "{service:?}");
        assert_eq!(
            parse(Some("observe")),
            Some(RateLimitMode::Observe),
            "{service:?}"
        );
        assert_eq!(
            parse(Some("enforce")),
            Some(RateLimitMode::Enforce),
            "{service:?}"
        );
        assert_eq!(
            parse(Some(" off ")),
            Some(RateLimitMode::Off),
            "{service:?}"
        );
        // An unknown mode is an error the service refuses to start with,
        // never a mode picked for it.
        for bogus in ["bogus", "Enforce", "on"] {
            assert!(
                matches!(
                    RateLimitMode::parse(service.mode_env(), Some(bogus), service.default_mode()),
                    Err(RateLimitConfigError::Mode { env, .. }) if env == service.mode_env()
                ),
                "{service:?} {bogus}"
            );
        }
    }
}

#[test]
fn an_unusable_store_url_is_a_config_error() {
    let config = RequestRateLimitConfig {
        service: RateLimitedService::Api,
        mode: RateLimitMode::Observe,
        limits: RateLimits::default(),
        redis_url: Some("not a url".to_string()),
    };
    assert!(matches!(
        RequestRateLimiter::with_config(config),
        Err(RateLimitConfigError::Store { .. })
    ));
}

#[tokio::test]
async fn off_or_no_redis_admit_everything() -> TestResult {
    for config in [
        RequestRateLimitConfig {
            service: RateLimitedService::Api,
            mode: RateLimitMode::Enforce,
            limits: limits(SLOW, vec![per_caller(CONNECT, SLOW)]),
            redis_url: None,
        },
        RequestRateLimitConfig {
            service: RateLimitedService::DataPlane,
            mode: RateLimitMode::Off,
            limits: limits(SLOW, vec![per_caller(CONNECT, SLOW)]),
            redis_url: Some("redis://127.0.0.1:1".to_string()),
        },
    ] {
        let limiter = RequestRateLimiter::with_config(config)?;
        assert!(!limiter.is_enabled());
        for _ in 0..3 {
            assert_eq!(limiter.check(&route(CONNECT)).await, Ok(()));
        }
    }
    Ok(())
}
