use super::*;

#[test]
fn authenticated_channel_allows_only_its_prevalidated_connection() {
    let claimed = std::sync::atomic::AtomicBool::new(false);
    claim_single_connection(&claimed).expect("initial connection is available");
    let error = claim_single_connection(&claimed).expect_err("reconnect must re-attest");
    assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
}

#[test]
fn a_hidden_pid_is_accepted_only_on_request_and_only_for_the_expected_uid() {
    let exact = ExpectedUdsPeer::new(42, 10_000);
    let namespaced = exact.or_outside_pid_namespace();
    for (pid, uid, exact_ok, namespaced_ok) in [
        (Some(42), 10_000, true, true),
        (Some(0), 10_000, false, true),
        (Some(43), 10_000, false, false),
        (None, 10_000, false, false),
        (Some(42), 10_001, false, false),
        (Some(0), 10_001, false, false),
    ] {
        assert_eq!(exact.matches(pid, uid), exact_ok, "{pid:?} {uid}");
        assert_eq!(namespaced.matches(pid, uid), namespaced_ok, "{pid:?} {uid}");
    }
}
