// The bytes each marker puts on the wire, and the bytes each detector
// accepts, spelled as literals: another process, possibly another version of
// it, writes or reads them, so a change here is a wire change.

use tonic::{Code, Status};

/// The entries a marker added, as they leave the process: every header but
/// the ones tonic writes for the code and message.
fn marker_headers(status: Status) -> (String, Vec<(String, String)>) {
    let response = status.into_http::<()>();
    let headers = response.headers();
    let code = headers
        .get("grpc-status")
        .expect("a status response names its code")
        .to_str()
        .unwrap()
        .to_owned();
    let mut entries: Vec<(String, String)> = headers
        .iter()
        .filter(|(name, _)| {
            !matches!(
                name.as_str(),
                "content-type" | "grpc-status" | "grpc-message"
            )
        })
        .map(|(name, value)| (name.as_str().to_owned(), value.to_str().unwrap().to_owned()))
        .collect();
    entries.sort();
    (code, entries)
}

/// A status as a peer sends it: its code, message and metadata as literal
/// header bytes.
fn status_from_wire(code: &str, message: &str, entries: &[(&'static str, &'static str)]) -> Status {
    let mut headers = http::HeaderMap::new();
    headers.insert("grpc-status", code.parse().unwrap());
    headers.insert("grpc-message", message.parse().unwrap());
    for (name, value) in entries {
        headers.insert(*name, value.parse().unwrap());
    }
    Status::from_header_map(&headers).expect("grpc-status makes it a status")
}

fn owned(entries: &[(&str, &str)]) -> Vec<(String, String)> {
    entries
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect()
}

#[test]
fn metadata_keys_are_the_wire_names() {
    assert_eq!(
        crate::DESIRED_STATE_APPLY_TERMINAL_METADATA,
        "space-desired-state-apply-terminal"
    );
    assert_eq!(
        crate::SANDBOX_SERVICE_ROUTE_ERROR_METADATA,
        "space-route-error"
    );
    assert_eq!(crate::SANDBOX_STATE_METADATA, "space-sandbox-state");
}

#[test]
fn desired_state_apply_terminal_wire_bytes() {
    assert_eq!(
        marker_headers(crate::mark_desired_state_apply_terminal(
            Status::failed_precondition("terminal")
        )),
        (
            "9".to_owned(),
            owned(&[("space-desired-state-apply-terminal", "1")])
        )
    );
    let sent = status_from_wire(
        "9",
        "terminal",
        &[("space-desired-state-apply-terminal", "1")],
    );
    assert!(crate::is_desired_state_apply_terminal(&sent));
    let other = status_from_wire(
        "9",
        "terminal",
        &[("space-desired-state-apply-terminal", "0")],
    );
    assert!(!crate::is_desired_state_apply_terminal(&other));
}

#[test]
fn sandbox_service_route_not_ready_wire_bytes() {
    assert_eq!(
        marker_headers(crate::sandbox_service_route_not_ready_status(
            Code::Unavailable,
            "not ready"
        )),
        (
            "14".to_owned(),
            owned(&[("space-route-error", "sandbox_service_route_not_ready")])
        )
    );
    for code in ["9", "14", "4"] {
        let sent = status_from_wire(
            code,
            "not ready",
            &[("space-route-error", "sandbox_service_route_not_ready")],
        );
        assert_eq!(
            crate::SandboxServiceRouteNotReady::from_status(&sent),
            Some(crate::SandboxServiceRouteNotReady),
            "{code}"
        );
        assert_eq!(
            crate::SandboxServiceRouteNotReady::from_metadata(sent.metadata()),
            Some(crate::SandboxServiceRouteNotReady),
            "{code}"
        );
    }
    // A sender that sets no marker is recognised by its message.
    let unmarked = status_from_wire("14", "sandbox service route is not applied", &[]);
    assert_eq!(
        crate::SandboxServiceRouteNotReady::from_status(&unmarked),
        Some(crate::SandboxServiceRouteNotReady)
    );
}

#[test]
fn sandbox_not_running_wire_bytes() {
    assert_eq!(
        marker_headers(crate::mark_sandbox_not_running(
            Status::failed_precondition("not running"),
            "suspended"
        )),
        (
            "9".to_owned(),
            owned(&[
                ("space-error-reason", "sandbox-not-running"),
                ("space-sandbox-state", "suspended"),
            ])
        )
    );
    let sent = status_from_wire(
        "9",
        "not running",
        &[
            ("space-error-reason", "sandbox-not-running"),
            ("space-sandbox-state", "suspended"),
        ],
    );
    assert_eq!(crate::sandbox_not_running_state(&sent), Some("suspended"));
    let stateless = status_from_wire(
        "9",
        "not running",
        &[("space-error-reason", "sandbox-not-running")],
    );
    assert_eq!(crate::sandbox_not_running_state(&stateless), Some(""));
}

#[test]
fn guest_path_not_found_wire_bytes() {
    assert_eq!(
        marker_headers(crate::mark_guest_path_not_found(Status::not_found(
            "missing"
        ))),
        (
            "5".to_owned(),
            owned(&[("space-error-reason", "guest-path-not-found")])
        )
    );
    let sent = status_from_wire(
        "5",
        "missing",
        &[("space-error-reason", "guest-path-not-found")],
    );
    assert!(crate::is_guest_path_not_found(&sent));
}

#[test]
fn guest_process_error_wire_bytes() {
    assert_eq!(
        marker_headers(crate::mark_guest_process_error(Status::not_found(
            "missing"
        ))),
        (
            "5".to_owned(),
            owned(&[("space-guest-process-error", "terminal")])
        )
    );
    let sent = status_from_wire("5", "missing", &[("space-guest-process-error", "terminal")]);
    assert!(crate::is_terminal_guest_process_error(&sent));
    assert_eq!(
        marker_headers(crate::mark_guest_process_error(Status::out_of_range(
            "past the end"
        ))),
        (
            "11".to_owned(),
            owned(&[("space-guest-process-error", "terminal")])
        )
    );
    let sent = status_from_wire(
        "11",
        "past the end",
        &[("space-guest-process-error", "terminal")],
    );
    assert!(crate::is_terminal_guest_process_error(&sent));
    // A guest's storage-full reason, as the guest sends it, is terminal.
    let full = status_from_wire("8", "full", &[("space-error-reason", "guest-storage-full")]);
    assert!(crate::is_terminal_guest_process_error(
        &crate::mark_guest_process_error(full)
    ));
}
