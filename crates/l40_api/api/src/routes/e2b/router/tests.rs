use super::{ecw_logged_path, is_restore_route};

#[test]
fn fork_log_path_does_not_retain_caller_controlled_sandbox_segment() {
    assert_eq!(
        ecw_logged_path("/sandboxes/caller-secret/fork"),
        "/sandboxes/{sandboxID}/fork"
    );
}

#[test]
fn only_connect_and_resume_are_restore_routes() {
    for path in [
        "/sandboxes/abc/connect",
        "/v2/sandboxes/abc/connect",
        "/sandboxes/abc/resume",
    ] {
        assert!(is_restore_route(path), "{path}");
    }
    for path in [
        "/sandboxes",
        "/v2/sandboxes",
        "/sandboxes/abc",
        "/sandboxes/abc/pause",
        "/sandboxes/abc/fork",
        "/sandboxes/abc/timeout",
        "/sandboxes//connect",
        "/sandboxes/abc/connect/extra",
        "/v2/sandboxes/abc/resume",
        "/v3/sandboxes/abc/connect",
    ] {
        assert!(!is_restore_route(path), "{path}");
    }
}
