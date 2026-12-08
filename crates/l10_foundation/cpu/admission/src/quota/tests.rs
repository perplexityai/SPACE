use super::*;

#[test]
fn codec_concurrency_resolves_explicit_and_auto() {
    assert_eq!(resolved_codec_concurrency(7), 7);
    assert!(
        resolved_codec_concurrency(0) >= 1,
        "auto sizing must grant at least one permit"
    );
}

#[test]
fn cpu_request_cores_parse_rejects_junk_and_zero() {
    assert_eq!(parse_cpu_request_cores("6"), Some(6));
    assert_eq!(parse_cpu_request_cores(" 1 "), Some(1));
    // Zero or malformed values must fall through to the next sizing source
    // rather than granting zero codec permits.
    assert_eq!(parse_cpu_request_cores("0"), None);
    assert_eq!(parse_cpu_request_cores(""), None);
    assert_eq!(parse_cpu_request_cores("100m"), None);
    assert_eq!(parse_cpu_request_cores("-1"), None);
}

#[test]
fn cores_from_cfs_quota_rounds_and_floors() {
    assert_eq!(cores_from_cfs_quota(600_000, 100_000), Some(6));
    assert_eq!(
        cores_from_cfs_quota(50_000, 100_000),
        Some(1),
        "0.5 core floors to 1"
    );
    assert_eq!(
        cores_from_cfs_quota(250_000, 100_000),
        Some(3),
        "2.5 rounds to 3"
    );
    assert_eq!(
        cores_from_cfs_quota(100_000, 0),
        None,
        "zero period is unusable"
    );
}
