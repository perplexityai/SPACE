use super::*;

const ROUTE: &str = "POST /v2/sandboxes/{sandboxID}/connect";

#[test]
fn unlisted_routes_use_the_builtin_rate_unless_the_document_sets_one() {
    for (document, expected) in [
        ("", 500.0),
        ("{}", 500.0),
        (r#"{"POST /v1/sandboxes": 200}"#, 500.0),
        (r#"{"default": 1000}"#, 1000.0),
    ] {
        let limits = RequestRateLimits::parse(document).expect("valid limits");
        assert_eq!(limits.rps(ROUTE), expected, "{document:?}");
    }
}

#[test]
fn a_document_lists_limits_by_route_with_a_default() {
    let parsed = RequestRateLimits::parse(&format!(
        r#"{{"default": 50, "{ROUTE}": 400, "POST /v2/sandboxes": 0.5}}"#
    ))
    .expect("valid document");
    assert_eq!(
        parsed,
        RequestRateLimits::new(
            50.0,
            HashMap::from([
                (ROUTE.to_owned(), 400.0),
                ("POST /v2/sandboxes".to_owned(), 0.5),
            ]),
        )
        .expect("valid limits")
    );
    assert_eq!(
        RequestRateLimits::parse("{}").expect("empty object"),
        RequestRateLimits::default()
    );
}

#[test]
fn a_document_that_is_not_an_object_of_limits_fails() {
    for document in [
        "not json",
        "[]",
        "5",
        "null",
        r#"{"POST /v1/sandboxes": 0}"#,
        r#"{"POST /v1/sandboxes": 0.0009}"#,
        r#"{"default": -5}"#,
        r#"{"POST /v1/sandboxes": "10"}"#,
        r#"{"POST /v1/sandboxes": {"cluster": 10}}"#,
        r#"{"POST /v1/sandboxes": null}"#,
    ] {
        assert!(RequestRateLimits::parse(document).is_err(), "{document:?}");
    }
    assert_eq!(
        RequestRateLimits::parse(r#"{"POST /v1/sandboxes": 0}"#)
            .expect_err("below the floor")
            .to_string(),
        "POST /v1/sandboxes: every limit must be at least 0.001, not 0"
    );
    assert!(matches!(
        RequestRateLimits::parse("[]"),
        Err(ParseLimitsError::Json { .. })
    ));
}

#[test]
fn a_blank_document_is_the_default_and_an_oversized_one_fails() {
    for document in ["", " ", " \n"] {
        assert_eq!(
            RequestRateLimits::parse(document).expect("blank"),
            RequestRateLimits::default(),
            "{document:?}"
        );
    }
    let at_cap = format!("{{}}{}", " ".repeat(MAX_DOCUMENT_BYTES - 2));
    assert_eq!(
        RequestRateLimits::parse(&at_cap).expect("at the cap"),
        RequestRateLimits::default()
    );
    let error = RequestRateLimits::parse(&format!("{at_cap} ")).expect_err("over the cap");
    assert!(
        matches!(error, ParseLimitsError::TooLarge { bytes } if bytes == MAX_DOCUMENT_BYTES + 1),
        "{error}"
    );
    assert_eq!(error.to_string(), "the document is over 65536 bytes");
}

#[test]
fn each_route_has_its_own_cluster_bucket() {
    let limits = RequestRateLimits::new(2.0, HashMap::from([(ROUTE.to_owned(), 400.0)]))
        .expect("valid limits");
    for (route, rate) in [(ROUTE, 400.0), ("GET /other", 2.0)] {
        assert_eq!(
            limits.bucket("test", route),
            (format!("test:cluster:{route}"), Quota { rate, burst: rate }),
            "{route}"
        );
    }
}

#[test]
fn a_bucket_holds_at_least_one_token() {
    let limits = RequestRateLimits::new(0.5, HashMap::new()).expect("valid limits");
    assert_eq!(
        limits.bucket("test", ROUTE).1,
        Quota {
            rate: 0.5,
            burst: 1.0
        }
    );
}

#[test]
fn a_mode_is_off_observe_or_enforce() {
    for (raw, mode) in [
        ("", RateLimitMode::Off),
        (" ", RateLimitMode::Off),
        ("off", RateLimitMode::Off),
        ("observe", RateLimitMode::Observe),
        (" enforce ", RateLimitMode::Enforce),
    ] {
        assert_eq!(raw.parse(), Ok(mode), "{raw:?}");
        if !raw.trim().is_empty() {
            assert_eq!(mode.to_string(), raw.trim());
        }
    }
    for raw in ["on", "true", "Enforce", "1"] {
        assert_eq!(
            raw.parse::<RateLimitMode>(),
            Err(ParseRateLimitModeError {
                raw: raw.to_owned()
            }),
        );
    }
}
