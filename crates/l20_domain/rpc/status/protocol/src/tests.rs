use std::time::Duration;

use pplx_space_common_grpc::{is_refused_before_start, refused_before_start};

use super::*;

#[test]
fn desired_state_apply_terminal_marker_round_trips_through_metadata() {
    let status = mark_desired_state_apply_terminal(Status::failed_precondition(
        "sandbox is failed; the guest is not reachable for loopback bridge operations",
    ));
    assert!(is_desired_state_apply_terminal(&status));
    // The marker is what distinguishes terminal from transient; a bare
    // FailedPrecondition (e.g. a still-initializing guest) is not terminal.
    assert!(!is_desired_state_apply_terminal(
        &Status::failed_precondition("guest_not_ready")
    ));
}

#[test]
fn process_errors_require_guest_provenance_and_distinguish_storage_from_admission() {
    for code in [
        Code::NotFound,
        Code::PermissionDenied,
        Code::InvalidArgument,
        Code::FailedPrecondition,
        Code::Unavailable,
        Code::DeadlineExceeded,
        Code::ResourceExhausted,
    ] {
        let raw = Status::new(code, "synthetic failure");
        assert!(!is_terminal_guest_process_error(&raw));
        let mut raw = raw;
        raw.metadata_mut()
            .insert(GUEST_PROCESS_ERROR_METADATA, "terminal".parse().unwrap());
        let marked = mark_guest_process_error(raw);
        assert_eq!(
            is_terminal_guest_process_error(&marked),
            matches!(
                code,
                Code::NotFound
                    | Code::PermissionDenied
                    | Code::InvalidArgument
                    | Code::FailedPrecondition
            )
        );
    }
    let mut full = Status::resource_exhausted("guest filesystem full");
    full.metadata_mut().insert(
        pplx_space_guest_status::ERROR_REASON_METADATA_KEY,
        pplx_space_guest_status::GUEST_STORAGE_FULL.parse().unwrap(),
    );
    assert!(is_terminal_guest_process_error(&mark_guest_process_error(
        full
    )));
}

#[test]
fn only_a_not_found_is_marked_as_a_missing_guest_path() {
    let marked = mark_guest_path_not_found(Status::not_found("No such file or directory"));
    assert!(is_guest_path_not_found(&marked));
    assert_eq!(marked.code(), Code::NotFound);
    assert_eq!(marked.message(), "No such file or directory");

    // Every other outcome passes through unmarked, including a refusal that
    // already carries a reason under the same key.
    for status in [
        Status::permission_denied("Permission denied"),
        Status::failed_precondition("Not a directory"),
        refused_before_start(
            Status::unavailable("guest shutting down"),
            Duration::from_secs(1),
        ),
    ] {
        let code = status.code();
        let passed = mark_guest_path_not_found(status);
        assert_eq!(passed.code(), code);
        assert!(!is_guest_path_not_found(&passed), "{code:?}");
    }
    assert!(is_refused_before_start(&mark_guest_path_not_found(
        refused_before_start(
            Status::unavailable("guest shutting down"),
            Duration::from_secs(1)
        )
    )));
    // An unmarked NOT_FOUND (a hop that does not know the sandbox) is not one.
    assert!(!is_guest_path_not_found(&Status::not_found(
        "sandbox not found"
    )));
}

#[test]
fn sandbox_not_running_round_trips_its_state_on_a_failed_precondition_only() {
    let marked = mark_sandbox_not_running(Status::failed_precondition("not started"), "suspended");
    assert_eq!(sandbox_not_running_state(&marked), Some("suspended"));
    assert_eq!(
        sandbox_not_running_state(&Status::failed_precondition("not started")),
        None
    );
    let unavailable = mark_sandbox_not_running(Status::unavailable("gone"), "suspended");
    assert_eq!(sandbox_not_running_state(&unavailable), None);
}

#[test]
fn parses_sandbox_service_route_not_ready_status() {
    let status =
        sandbox_service_route_not_ready_status(Code::FailedPrecondition, "guest still converging");
    assert_eq!(
        SandboxServiceRouteNotReady::from_metadata(status.metadata()),
        Some(SandboxServiceRouteNotReady)
    );
    assert_eq!(
        SandboxServiceRouteNotReady::from_status(&status),
        Some(SandboxServiceRouteNotReady)
    );

    let legacy = Status::unavailable("sandbox service route port exposure is not applied");
    assert_eq!(
        SandboxServiceRouteNotReady::from_metadata(legacy.metadata()),
        None
    );
    assert_eq!(
        SandboxServiceRouteNotReady::from_status(&legacy),
        Some(SandboxServiceRouteNotReady)
    );

    assert_eq!(
        SandboxServiceRouteNotReady::from_status(&Status::failed_precondition("runtime missing")),
        None
    );

    let wrong_code =
        sandbox_service_route_not_ready_status(Code::Internal, "carries marker metadata");
    assert_eq!(SandboxServiceRouteNotReady::from_status(&wrong_code), None);
}

mod wire;
