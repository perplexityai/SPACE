use super::*;

const ROUTE: &str = "POST /v2/sandboxes/{sandboxID}/connect";

#[test]
fn a_document_lists_limits_by_route_with_a_default() {
    let parsed = RequestRateLimits::parse(&format!(
        r#"{{"default": 50, "{ROUTE}": 400, "POST /v2/sandboxes": 0.5}}"#
    ))
    .expect("valid document");
    assert_eq!(
        parsed,
        RequestRateLimits {
            default: 50.0,
            routes: HashMap::from([
                (ROUTE.to_owned(), 400.0),
                ("POST /v2/sandboxes".to_owned(), 0.5),
            ]),
        }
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
        RequestRateLimits::parse(r#"{"POST /v1/sandboxes": 0}"#),
        Err("POST /v1/sandboxes: every limit must be at least 0.001".to_owned())
    );
}

#[test]
fn a_blank_document_is_the_default_and_an_oversized_one_fails() {
    for document in ["", " ", " \n"] {
        assert_eq!(
            RequestRateLimits::parse(document),
            Ok(RequestRateLimits::default()),
            "{document:?}"
        );
    }
    let at_cap = format!("{{}}{}", " ".repeat(MAX_DOCUMENT_BYTES - 2));
    assert_eq!(
        RequestRateLimits::parse(&at_cap),
        Ok(RequestRateLimits::default())
    );
    assert_eq!(
        RequestRateLimits::parse(&format!("{at_cap} ")),
        Err("the document is over 65536 bytes".to_owned())
    );
}

#[test]
fn each_route_has_its_own_cluster_bucket() {
    let limits = RequestRateLimits {
        default: 2.0,
        routes: HashMap::from([(ROUTE.to_owned(), 400.0)]),
    };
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
    let limits = RequestRateLimits {
        default: 0.5,
        routes: HashMap::new(),
    };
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
        assert_eq!(RateLimitMode::parse(raw), Ok(mode), "{raw:?}");
        if !raw.trim().is_empty() {
            assert_eq!(mode.as_str(), raw.trim());
        }
    }
    for raw in ["on", "true", "Enforce", "1"] {
        RateLimitMode::parse(raw).expect_err(raw);
    }
}
