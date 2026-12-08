use pplx_space_test_env::TestResult;

use super::*;
use crate::DEFAULT_RPS;
use crate::tests::{CONNECT, CREATE, RESUME, limits, route, slow_limit};

#[test]
fn limits_are_one_number_per_resource_name_and_a_default() {
    let parsed = parse_limits(
        r#"{"default": 50,
            "POST /v2/sandboxes/{sandboxID}/connect": {"rps": 400, "scope": "cluster"},
            "post_/sandboxes/_sandboxid_/resume": 0.5,
            "post_/v2/sandboxes": {"rps": 7, "scope": "sandbox"},
            "get_/sandboxes": {"rps": 3}}"#,
    )
    .expect("valid limits");
    assert_eq!(
        parsed,
        limits(
            50.0,
            vec![
                RateLimit {
                    route: "get_/sandboxes".to_string(),
                    rps: 3.0,
                    scope: LimitScope::Sandbox,
                },
                RateLimit {
                    route: RESUME.to_string(),
                    rps: 0.5,
                    scope: LimitScope::Sandbox,
                },
                RateLimit {
                    route: CREATE.to_string(),
                    rps: 7.0,
                    scope: LimitScope::Sandbox,
                },
                RateLimit {
                    route: CONNECT.to_string(),
                    rps: 400.0,
                    scope: LimitScope::Cluster,
                },
            ]
        )
    );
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
        r#"{"post_/v1/sandboxes": {"scope": "cluster"}}"#,
        r#"{"post_/v1/sandboxes": {"rps": 0, "scope": "cluster"}}"#,
        r#"{"post_/v1/sandboxes": {"rps": 10, "scope": "tenant"}}"#,
        r#"{"post_/v1/sandboxes": {"rps": 10, "scope": 1}}"#,
        r#"{"post_/v1/sandboxes": {"rps": 10, "burst": 20}}"#,
        r#"{"post_/v1/sandboxes": [10]}"#,
        // The default is per sandbox and takes only a number.
        r#"{"default": {"rps": 10, "scope": "cluster"}}"#,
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
        let limiter = RequestRateLimiter::with_config(config)?;
        assert!(!limiter.is_enabled());
        for _ in 0..3 {
            assert_eq!(limiter.check(&route(CONNECT)).await, Ok(()));
        }
    }
    Ok(())
}
