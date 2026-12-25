use super::*;

/// The codes that the crate decides on.
const DECIDED_ON: [&str; 15] = [
    "AccessDenied",
    "InvalidAccessKeyId",
    "InvalidClientTokenId",
    "NoSuchBucket",
    "NoSuchKey",
    "PreconditionFailed",
    "RequestLimitExceeded",
    "RequestThrottled",
    "RequestThrottledException",
    "SlowDown",
    "Throttling",
    "ThrottlingException",
    "TooManyRequests",
    "TooManyRequestsError",
    "TooManyRequestsException",
];

#[test]
fn a_code_the_crate_decides_on_is_its_own_tag() {
    for code in DECIDED_ON {
        assert_eq!(error_code_tag(code), code);
    }
    for code in [
        "RequestLimitExceeded",
        "RequestThrottled",
        "RequestThrottledException",
        "SlowDown",
        "Throttling",
        "ThrottlingException",
        "TooManyRequests",
        "TooManyRequestsError",
        "TooManyRequestsException",
    ] {
        assert!(
            crate::is_s3_rate_limited(Some(code), None),
            "{code} is a code of a throttled request"
        );
    }
}

#[test]
fn a_name_for_a_failure_with_no_code_is_its_own_tag() {
    for name in ["construction", "dispatch", "timeout", "unknown"] {
        assert_eq!(error_code_tag(name), name);
    }
    for (status, name) in [
        (None, "unknown"),
        (Some(302), "http_other"),
        (Some(400), "http_4xx"),
        (Some(429), "http_429"),
        (Some(500), "http_5xx"),
        (Some(503), "http_503"),
    ] {
        assert_eq!(crate::http_status_code_label(status), name);
        assert_eq!(error_code_tag(name), name);
    }
}

#[test]
fn any_other_code_is_the_tag_other() {
    let long = "A".repeat(1 << 20);
    for code in [
        "",
        "MadeUpButWellFormed",
        "accessdenied",
        "AccessDenied ",
        "MADEUPKEYID7731",
        "made+up/session=token/Zm9vYmFyYmF6cXV4==",
        "Invalid\nToken",
        "a,b:c|#d",
        long.as_str(),
    ] {
        assert_eq!(error_code_tag(code), "other", "{:?}", code.get(..40));
    }
}

#[test]
fn a_thousand_unknown_codes_are_one_tag() {
    let mut tags: Vec<&str> = (0..1000)
        .map(|index| error_code_tag(&format!("MadeUpCode{index}")))
        .collect();
    tags.sort_unstable();
    tags.dedup();
    assert_eq!(tags, ["other"]);
}

#[test]
fn the_list_of_tags_is_short_and_has_no_tag_twice() {
    let mut tags = ERROR_CODE_TAGS.to_vec();
    tags.sort_unstable();
    tags.dedup();
    assert_eq!(tags.len(), ERROR_CODE_TAGS.len());
    assert!(tags.len() < 96, "{} tags", tags.len());
    assert!(!tags.contains(&OTHER_ERROR_CODE));
}
