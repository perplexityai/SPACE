use super::*;

#[test]
fn uds_per_sandbox_limit_status_round_trips_through_metadata() {
    let status =
        uds_per_sandbox_limit_exceeded_status("SpacedStat UDS per-sandbox limiter exceeded");

    assert_eq!(
        UdsPerSandboxLimitExceeded::from_status(&status),
        Some(UdsPerSandboxLimitExceeded)
    );
}

#[test]
fn uds_per_sandbox_limit_requires_metadata() {
    let status = Status::resource_exhausted("SpacedStat UDS per-sandbox limiter exceeded");

    assert_eq!(UdsPerSandboxLimitExceeded::from_status(&status), None);
}

#[test]
fn guest_connect_refusal_is_an_application_precondition_only() {
    for kind in [
        std::io::ErrorKind::ConnectionRefused,
        std::io::ErrorKind::TimedOut,
        std::io::ErrorKind::ConnectionReset,
        std::io::ErrorKind::PermissionDenied,
        std::io::ErrorKind::Other,
    ] {
        // Identical text must not affect classification.
        let status = guest_service_connect_status(&std::io::Error::new(kind, "connection refused"));
        let refused = kind == std::io::ErrorKind::ConnectionRefused;
        assert_eq!(
            status.code(),
            if refused {
                Code::FailedPrecondition
            } else {
                Code::Unavailable
            }
        );
        assert_eq!(
            GuestServiceUnavailable::from_status(&status).is_some(),
            refused
        );
        let decoded = Status::from_header_map(status.clone().into_http::<()>().headers()).unwrap();
        assert_eq!(
            GuestServiceUnavailable::from_status(&decoded).is_some(),
            refused
        );
        assert!(!crate::should_reconnect_status(&status) || !refused);
    }
    for code in [Code::FailedPrecondition, Code::Unavailable, Code::Internal] {
        assert_eq!(
            GuestServiceUnavailable::from_status(&Status::new(
                code,
                "Sandbox service is not reachable"
            )),
            None
        );
        if code != Code::FailedPrecondition {
            let marked = GuestServiceUnavailable.into_status();
            let wrong_code =
                Status::with_metadata(code, marked.message(), marked.metadata().clone());
            assert_eq!(GuestServiceUnavailable::from_status(&wrong_code), None);
        }
    }
}

#[test]
fn refused_before_start_round_trips_with_its_retry_hint() {
    let status = refused_before_start(
        Status::resource_exhausted("too many concurrent filesystem file operations"),
        Duration::from_millis(1500),
    );
    assert!(is_refused_before_start(&status));
    assert_eq!(retry_after(&status), Some(Duration::from_millis(1500)));
    assert_eq!(status.code(), Code::ResourceExhausted);
    assert_eq!(
        status.message(),
        "too many concurrent filesystem file operations"
    );
    // The guest's storage-full reason shares the key but is not a refusal.
    let mut full = Status::resource_exhausted("guest filesystem full");
    full.metadata_mut().insert(
        pplx_space_guest_status::ERROR_REASON_METADATA_KEY,
        pplx_space_guest_status::GUEST_STORAGE_FULL.parse().unwrap(),
    );
    assert!(!is_refused_before_start(&full));
    assert!(!is_refused_before_start(&Status::resource_exhausted(
        "unmarked"
    )));
}

#[test]
fn uds_per_sandbox_limit_is_a_refusal_before_start() {
    let status = uds_per_sandbox_limit_exceeded_status("per-sandbox limit");
    assert!(is_refused_before_start(&status));
    assert!(retry_after(&status).is_some());
    assert_eq!(
        UdsPerSandboxLimitExceeded::from_status(&status),
        Some(UdsPerSandboxLimitExceeded)
    );
}

// A refusal arrived over a working transport: neither a TCP failure to
// retry nor a reason to redial.
#[test]
fn refusals_are_not_transport_failures() {
    for code in [Code::Unavailable, Code::Unknown, Code::ResourceExhausted] {
        let refused = refused_before_start(
            Status::new(code, "guest shutting down"),
            Duration::from_secs(1),
        );
        assert!(!crate::is_temporary_tcp_failure(&refused));
        assert!(!crate::should_reconnect_status(&refused));
    }
    assert!(crate::is_temporary_tcp_failure(&Status::unavailable(
        "transport closed"
    )));
    assert!(crate::should_reconnect_status(&Status::unavailable(
        "transport closed"
    )));
}

#[test]
fn stripping_the_not_ready_mark_keeps_the_rest_of_the_status() {
    let marked = with_retry_after(
        RetryableNotReady.mark(Status::unavailable("not ready")),
        Duration::from_millis(250),
    );
    assert_eq!(
        RetryableNotReady::from_status(&marked),
        Some(RetryableNotReady)
    );
    let relayed = RetryableNotReady::strip(marked);
    assert_eq!(relayed.code(), Code::Unavailable);
    assert_eq!(RetryableNotReady::from_status(&relayed), None);
    assert_eq!(retry_after(&relayed), Some(Duration::from_millis(250)));
}
